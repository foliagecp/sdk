// Foliage primary statefun system package.
// Provides shared system functions for statefun packages
package system

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/foliagecp/easyjson"
	lg "github.com/foliagecp/sdk/statefun/logger"
)

var (
	GlobalPrometrics *Prometrics
)

type FinalFunc func()

type FinalFunctions struct {
	finalFuncs []FinalFunc
}

func NewFinalFunctions() *FinalFunctions {
	return &FinalFunctions{
		finalFuncs: []FinalFunc{},
	}
}

func (ff *FinalFunctions) Add(f FinalFunc) {
	ff.finalFuncs = append(ff.finalFuncs, f)
}

func (ff *FinalFunctions) Exec() {
	for _, f := range ff.finalFuncs {
		f()
	}
}

// refMutex wraps a sync.RWMutex together with a reference counter.
type refMutex struct {
	mu   sync.RWMutex
	refs int32
}

// keyMutexShardCount is how many independent shards the per-key lock table is
// split into. Lock/unlock of keys in different shards never contend on the same
// map mutex, so high-concurrency graph writes (each locking several keys) no
// longer serialize on a single global mutex. Power of two => the shard index is
// a cheap mask. Cost is keyMutexShardCount tiny empty maps.
const keyMutexShardCount = 64

type keyMutexShard struct {
	m  map[interface{}]*refMutex // map[key] => *refMutex
	mx sync.Mutex                // protects this shard's map
}

// KeyMutex provides per-key read-write mutexes with automatic cleanup.
// Multiple readers can access a key concurrently if no writer holds the lock.
// The key table is sharded so operations on different keys do not serialize on
// one global map mutex.
type KeyMutex struct {
	shards []keyMutexShard
}

// NewKeyMutex constructs a new KeyMutex.
func NewKeyMutex() *KeyMutex {
	k := &KeyMutex{shards: make([]keyMutexShard, keyMutexShardCount)}
	for i := range k.shards {
		k.shards[i].m = make(map[interface{}]*refMutex)
	}
	return k
}

// shardFor returns the shard owning key (FNV-1a over string keys; non-string
// keys — none in practice — land deterministically in shard 0, still correct).
func (k *KeyMutex) shardFor(key interface{}) *keyMutexShard {
	var h uint32 = 2166136261 // FNV-1a offset basis
	if s, ok := key.(string); ok {
		for i := 0; i < len(s); i++ {
			h ^= uint32(s[i])
			h *= 16777619
		}
	}
	return &k.shards[h&(keyMutexShardCount-1)]
}

// acquire finds-or-creates the refMutex for key in its shard and bumps refs.
func (k *KeyMutex) acquire(key interface{}) *refMutex {
	sh := k.shardFor(key)
	sh.mx.Lock()
	rm, ok := sh.m[key]
	if !ok {
		rm = &refMutex{}
		sh.m[key] = rm
	}
	atomic.AddInt32(&rm.refs, 1)
	sh.mx.Unlock()
	return rm
}

// release decrements refs for key and deletes the entry when it reaches zero.
func (k *KeyMutex) release(key interface{}, rm *refMutex) {
	sh := k.shardFor(key)
	sh.mx.Lock()
	if atomic.AddInt32(&rm.refs, -1) == 0 {
		delete(sh.m, key)
	}
	sh.mx.Unlock()
}

// Lock acquires exclusive (write) lock for the specified key.
func (k *KeyMutex) Lock(key interface{}) {
	k.acquire(key).mu.Lock()
}

// TryLock acquires the exclusive (write) lock for the key only if it is free
// at once. Returns true if acquired (caller must Unlock), false otherwise
// (caller must NOT Unlock).
func (k *KeyMutex) TryLock(key interface{}) bool {
	rm := k.acquire(key)
	if rm.mu.TryLock() {
		return true
	}
	k.release(key, rm)
	return false
}

// LockTimeout acquires an exclusive (write) lock for the key, giving up after
// `timeout` if it cannot be obtained. Returns true if acquired (caller must
// Unlock), false on timeout (caller must NOT Unlock). It bounds how long a
// caller blocks on a contended key, so a stuck lock holder cannot make
// waiters hang indefinitely.
func (k *KeyMutex) LockTimeout(key interface{}, timeout time.Duration) bool {
	rm := k.acquire(key)
	if rm.mu.TryLock() {
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-timer.C:
			k.release(key, rm)
			return false
		case <-ticker.C:
			if rm.mu.TryLock() {
				return true
			}
		}
	}
}

// RLockTimeout is the shared-lock counterpart of LockTimeout.
func (k *KeyMutex) RLockTimeout(key interface{}, timeout time.Duration) bool {
	rm := k.acquire(key)
	if rm.mu.TryRLock() {
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-timer.C:
			k.release(key, rm)
			return false
		case <-ticker.C:
			if rm.mu.TryRLock() {
				return true
			}
		}
	}
}

// Unlock releases an exclusive (write) lock for the specified key.
func (k *KeyMutex) Unlock(key interface{}) {
	sh := k.shardFor(key)
	sh.mx.Lock()
	rm, ok := sh.m[key]
	if !ok {
		sh.mx.Unlock()
		panic("KeyMutex: unlock of unlocked key")
	}
	rm.mu.Unlock()
	if atomic.AddInt32(&rm.refs, -1) == 0 {
		delete(sh.m, key)
	}
	sh.mx.Unlock()
}

// RLock acquires a shared (read) lock for the specified key.
func (k *KeyMutex) RLock(key interface{}) {
	k.acquire(key).mu.RLock()
}

// RUnlock releases a shared (read) lock for the specified key.
func (k *KeyMutex) RUnlock(key interface{}) {
	sh := k.shardFor(key)
	sh.mx.Lock()
	rm, ok := sh.m[key]
	if !ok {
		sh.mx.Unlock()
		panic("KeyMutex: runlock of unlocked key")
	}
	rm.mu.RUnlock()
	if atomic.AddInt32(&rm.refs, -1) == 0 {
		delete(sh.m, key)
	}
	sh.mx.Unlock()
}

// EntryCountForTest returns the number of live per-key entries across all
// shards. Entries are refcounted and removed on final unlock, so on a
// quiesced KeyMutex this must be zero — leak tests assert exactly that.
// Test-only observability; briefly takes each shard mutex in turn.
func (k *KeyMutex) EntryCountForTest() int {
	total := 0
	for i := range k.shards {
		k.shards[i].mx.Lock()
		total += len(k.shards[i].m)
		k.shards[i].mx.Unlock()
	}
	return total
}

func UniqueStrings(input []string) []string {
	seen := make(map[string]struct{})
	var result []string
	for _, val := range input {
		if _, exists := seen[val]; !exists {
			seen[val] = struct{}{}
			result = append(result, val)
		}
	}
	return result
}

func SortJSONs(jsonArray []*easyjson.JSON, fields []string) []*easyjson.JSON {
	sorted := make([]*easyjson.JSON, len(jsonArray))
	copy(sorted, jsonArray)

	sort.Slice(sorted, func(i, j int) bool {
		for _, field := range fields {
			// Split the field into field name and sorting direction
			parts := strings.Split(field, ":")
			fieldName := parts[0]
			direction := "asc" // Default direction is ascending
			if len(parts) > 1 {
				direction = strings.ToLower(parts[1])
			}

			// Get field values for comparison
			valI := sorted[i].GetByPath(fieldName)
			valJ := sorted[j].GetByPath(fieldName)

			// Determine the types of the values
			valIType := 0
			if valI.IsNumeric() {
				valIType = 1
			}
			if valI.IsString() {
				valIType = 2
			}
			if valI.IsBool() {
				valIType = 3
			}

			valJType := 0
			if valJ.IsNumeric() {
				valJType = 1
			}
			if valJ.IsString() {
				valJType = 2
			}
			if valJ.IsBool() {
				valJType = 3
			}

			// Treat missing values as smaller
			if valIType == 0 || valJType == 0 {
				if valIType != 0 {
					return direction == "asc"
				}
				if valJType != 0 {
					return direction == "dsc"
				}
				// If both are missing, move to the next field
				continue
			}

			// Compare based on type
			var less, equal bool
			switch valIType {
			case 1: // Numeric comparison
				if valJType == 1 {
					vi := valI.AsNumericDefault(0)
					vj := valJ.AsNumericDefault(0)
					if vi != vj {
						less = vi < vj
					} else {
						equal = true
					}
				}
			case 2: // String comparison
				if valJType == 2 {
					vi := valI.AsStringDefault("")
					vj := valJ.AsStringDefault("")
					if vi != vj {
						less = vi < vj
					} else {
						equal = true
					}
				}
			case 3: // Boolean comparison
				if valJType == 3 {
					vi := valI.AsBoolDefault(false)
					vj := valJ.AsBoolDefault(false)
					if vi != vj {
						less = !vi && vj
					} else {
						equal = true
					}
				}
			}

			// If not equal, respect sorting direction
			if !equal {
				if less {
					return direction == "asc"
				}
				return direction == "dsc"
			}
			// If equal, move to the next field
		}
		// If all fields are equal, maintain original order
		return false
	})

	return sorted
}

func SortUUIDs(uuids []string, ascending bool) []string {
	sorted := make([]string, len(uuids))
	copy(sorted, uuids)
	if ascending {
		sort.Strings(sorted)
	} else {
		sort.Sort(sort.Reverse(sort.StringSlice(sorted)))
	}
	return sorted
}

func StrToBase64(xmlText string) string {
	xmlBytes := []byte(xmlText)
	base64Encoded := base64.StdEncoding.EncodeToString(xmlBytes)
	return base64Encoded
}

func Base64ToStr(base64Encoded string) string {
	xmlBytes, err := base64.StdEncoding.DecodeString(base64Encoded)
	if err != nil {
		return ""
	}
	return string(xmlBytes)
}

func MsgOnErrorReturn(retVars ...interface{}) {
	le := lg.GetLogger()
	for _, retVar := range retVars {
		if err, ok := retVar.(error); ok {
			le.Error(context.TODO(), fmt.Sprintf("%s\n", err))
		}
	}
}

func GetEnvMustProceed[T interface{}](key string, defaultVal T) T {
	v, _ := GetEnv(key, defaultVal)
	return v
}

func GetEnv[T interface{}](key string, defaultVal T) (value T, err error) {
	value = defaultVal
	err = nil

	if strValue, exists := os.LookupEnv(key); exists {
		switch interface{}(defaultVal).(type) {
		case string:
			value = interface{}(strValue).(T)
		case uint:
			v, e := strconv.ParseUint(strValue, 10, 0)
			value = interface{}(uint(v)).(T)
			err = e
		case uint8:
			v, e := strconv.ParseUint(strValue, 10, 8)
			value = interface{}(uint8(v)).(T)
			err = e
		case uint16:
			v, e := strconv.ParseUint(strValue, 10, 16)
			value = interface{}(uint16(v)).(T)
			err = e
		case uint32:
			v, e := strconv.ParseUint(strValue, 10, 32)
			value = interface{}(uint32(v)).(T)
			err = e
		case uint64:
			v, e := strconv.ParseUint(strValue, 10, 0)
			value = interface{}(v).(T)
			err = e
		case int:
			v, e := strconv.ParseInt(strValue, 10, 0)
			value = interface{}(int(v)).(T)
			err = e
		case int8:
			v, e := strconv.ParseInt(strValue, 10, 8)
			value = interface{}(int8(v)).(T)
			err = e
		case int16:
			v, e := strconv.ParseInt(strValue, 10, 16)
			value = interface{}(int16(v)).(T)
			err = e
		case int32:
			v, e := strconv.ParseInt(strValue, 10, 32)
			value = interface{}(int32(v)).(T)
			err = e
		case int64:
			v, e := strconv.ParseInt(strValue, 10, 64)
			value = interface{}(v).(T)
			err = e
		case bool:
			v, e := strconv.ParseBool(strValue)
			value = interface{}(v).(T)
			err = e
		case float32:
			v, e := strconv.ParseFloat(strValue, 32)
			value = interface{}(float32(v)).(T)
			err = e
		case float64:
			v, e := strconv.ParseFloat(strValue, 64)
			value = interface{}(v).(T)
			err = e
		}
	}
	return
}

func IntToStr(i int64) string {
	return strconv.FormatInt(i, 10)
}

func Str2Int(s string) int64 {
	value, err := strconv.ParseInt(s, 10, 64)
	if err == nil {
		return value
	}
	return 0
}

func Str2Bool(boolStr string) bool {
	s := strings.ToLower(boolStr)
	return s == "true" || s == "1"
}

func MapsUnion[T interface{}](m1 map[string]T, m2 map[string]T) map[string]T {
	merged := make(map[string]T)
	for k1, v1 := range m1 {
		merged[k1] = v1
	}
	for k2, v2 := range m2 {
		merged[k2] = v2
	}
	return merged
}

func MapsIntersection[T interface{}](m1 map[string]T, m2 map[string]T, valuesFromMap1 bool) map[string]T {
	intersection := make(map[string]T)
	for k, v1 := range m1 {
		if v2, ok := m2[k]; ok {
			if valuesFromMap1 {
				intersection[k] = v1
			} else {
				intersection[k] = v2
			}

		}
	}
	return intersection
}

func Int64ToBytes(v int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(v))
	return b
}

func BytesToInt64(v []byte) int64 {
	if len(v) < 8 {
		return 0
	}
	return int64(binary.LittleEndian.Uint64(v))
}

func Float64ToBytes(f float64) []byte {
	buf := new(bytes.Buffer)
	err := binary.Write(buf, binary.LittleEndian, f)
	if err != nil {
		return []byte{}
	}
	return buf.Bytes()
}

func BytesToFloat64(b []byte) float64 {
	buf := bytes.NewReader(b)
	var f float64
	err := binary.Read(buf, binary.LittleEndian, &f)
	if err != nil {
		return 0.0
	}
	return f
}

func StringToFloat(s string) float64 {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0
	}
	return f
}

func BoolToBytes(b bool) []byte {
	if b {
		return []byte{1}
	}
	return []byte{0}
}

func BytesToBool(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	return data[0] != 0
}

var (
	// lastTimeNs is the last value GetCurrentTimeNs returned in this process.
	lastTimeNs atomic.Int64
	// wallClockShiftNs moves the wall clock GetCurrentTimeNs reads; only
	// ShiftWallClockForTest sets it.
	wallClockShiftNs atomic.Int64
	// clockBehind is set while the wall clock is behind lastTimeNs by more
	// than clockStepBackWarnNs, so that one step back is logged once.
	clockBehind atomic.Bool
	// clockStepBackWarnings counts the steps back that were logged.
	clockStepBackWarnings atomic.Int64
)

const clockStepBackWarnNs = int64(time.Second)

// GetCurrentTimeNs returns the wall clock in nanoseconds, and a value greater
// than every value it returned before in this process.
//
// Operation times (op_time) and the times of cache writes come from here, and
// the graph keeps, for every key, the write with the latest time. The wall
// clock can step back: a virtual machine whose clock is synced to its host's,
// or an NTP step. Then an operation sent after another got an earlier time:
// a restore that came after a delete answered ok and changed nothing, and the
// next delete was refused as stale. So while the wall clock is behind the last
// value returned, each call returns that value plus one nanosecond, and once
// the wall clock passes it, the wall clock again. The value is ahead of the
// wall clock by at most the step back; it never runs away, as a call takes
// far more than a nanosecond. Two calls never return the same value, so two
// operations of one process never tie.
//
// The order holds within one process. Operations stamped by different hosts
// are ordered by their wall clocks, as before.
func GetCurrentTimeNs() int64 {
	now := time.Now().UnixNano() + wallClockShiftNs.Load()
	for {
		last := lastTimeNs.Load()
		next := now
		if next <= last {
			next = last + 1
		}
		if !lastTimeNs.CompareAndSwap(last, next) {
			continue
		}
		if next-now > clockStepBackWarnNs {
			if clockBehind.CompareAndSwap(false, true) {
				clockStepBackWarnings.Add(1)
				lg.Logf(lg.WarnLevel,
					"the wall clock went back by %s; operation times continue from the last one until the clock catches up",
					time.Duration(next-now))
			}
		} else if next == now && clockBehind.Load() {
			clockBehind.Store(false)
		}
		return next
	}
}

// ShiftWallClockForTest moves the wall clock GetCurrentTimeNs reads by d
// (negative: a step back) and returns the call that moves it back.
func ShiftWallClockForTest(d time.Duration) (undo func()) {
	wallClockShiftNs.Add(int64(d))
	return func() { wallClockShiftNs.Add(-int64(d)) }
}

func GetUniqueStrID() string {
	baseStr := fmt.Sprintf("%d-%f", GetCurrentTimeNs(), rand.Float64())
	data := []byte(baseStr)
	hash := md5.Sum(data)
	id := hex.EncodeToString(hash[:])
	return id
}

func GetHashStr(str string) string {
	data := []byte(str)
	hash := md5.Sum(data)
	id := hex.EncodeToString(hash[:])
	return id
}
