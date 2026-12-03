package crud_test

import (
	"time"

	"github.com/foliagecp/easyjson"
	"github.com/foliagecp/sdk/embedded/graph/crud"
	"github.com/foliagecp/sdk/statefun/system"
)

// The race acceptance round of 2026-12-03 failed in
// Test_TrashCan_ConcurrentRestoreAndTypeReadKeepSingleMembership: the wall
// clock of the Docker VM stepped back about 2ms, and replies came "before"
// their requests were sent. The restore sent after a delete was stamped
// earlier than the delete: it answered ok and changed nothing, the object
// stayed in the bin, and the next delete was refused as stale.
//
// Here the clock steps back 2ms after every delete and stays there, as it
// did. Each restore must bring the object back and each delete must park it.
func (s *TrashCanTestSuite) Test_TrashCan_ClockStepBackBetweenDeleteAndRestore() {
	s.boot()
	const typeName, id = "clock-step", "clock-step-object"
	s.Require().NoError(s.cmdb.TypeCreate(typeName))
	s.Require().NoError(s.cmdb.ObjectCreate(id, typeName, easyjson.NewJSONObject()))

	for generation := 1; generation <= 3; generation++ {
		s.Require().NoErrorf(s.cmdb.ObjectDelete(id), "generation %d: the delete was refused", generation)
		s.Require().Truef(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, id), "generation %d: the delete did not park the object", generation)

		s.T().Cleanup(system.ShiftWallClockForTest(-2 * time.Millisecond))

		body := easyjson.NewJSONObjectWithKeyValue("generation", easyjson.NewJSON(generation))
		s.Require().NoErrorf(s.cmdb.ObjectCreate(id, typeName, body), "generation %d: the restore after the clock stepped back failed", generation)
		s.Require().Truef(s.typeHoldsObject(typeName, id), "generation %d: the restore answered ok, but the object is not back in its type", generation)
		s.Require().Falsef(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, id), "generation %d: the restore answered ok, but the object is still in the bin", generation)
		read, err := s.cmdb.ObjectRead(id)
		s.Require().NoErrorf(err, "generation %d: the restored object does not read", generation)
		s.Require().Equalf(int64(generation), read.GetByPath("body.generation").AsInt64Default(0), "generation %d: the restore did not write its body", generation)
	}
	s.Require().NoError(s.cmdb.ObjectDelete(id), "the last delete was refused")
}
