// Foliage tests main package.
// Provides configurable running of different test samples that goes along with the SDK.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	lg "github.com/foliagecp/sdk/statefun/logger"
)

func main() {
	helpFlag :=
		flag.Bool(
			"h",
			false,
			"Show help message",
		)
	helpFlagAlias :=
		flag.Bool(
			"help",
			false,
			"Show help message (alias)",
		)
	logLevelFlag := flag.Int("ll", lg.DefaultCLILevel, lg.CLILevelHelp)
	logReportCallerFlag :=
		flag.Bool(
			"lrp",
			false,
			"Log report caller shows file name and line number where log originates from",
		)

	flag.Parse()

	if *helpFlag || *helpFlagAlias {
		fmt.Println("usage: foliage [option]")
		fmt.Println("Options:")
		flag.PrintDefaults()
		return
	}

	level, err := lg.LevelFromCLI(*logLevelFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	le := lg.GetLogger()

	le.SetOptions(
		os.Stdout,
		level,
		*logReportCallerFlag,
		true,
	)

	le.Infof(context.TODO(), "hello %s", "world")

	Start()
}
