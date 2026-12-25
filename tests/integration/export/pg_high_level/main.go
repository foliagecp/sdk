// Foliage export test package — semantic (high-level) PostgreSQL dumper.
// Tests the full export pipeline with CMDB-level classification:
// CMDB CRUD → WAL → ExportCommitter → SemanticTranslator → SemanticPGDumper → PostgreSQL.
package main

import (
	"flag"
	"fmt"
	"os"

	lg "github.com/foliagecp/sdk/statefun/logger"
)

func main() {
	helpFlag := flag.Bool("h", false, "Show help message")
	logLevelFlag := flag.Int("ll", lg.DefaultCLILevel, lg.CLILevelHelp)
	logReportCallerFlag := flag.Bool("lrp", false, "Log report caller")

	flag.Parse()

	if *helpFlag {
		fmt.Println("usage: foliage-semantic-export-test [option]")
		fmt.Println("Options:")
		flag.PrintDefaults()
		return
	}

	level, err := lg.LevelFromCLI(*logLevelFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	lg.SetDefaultOptions(os.Stdout, level, *logReportCallerFlag)

	Start()
}
