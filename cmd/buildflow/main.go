// Command buildflow is the single Buildflow binary. Subcommands run the brain,
// the cell agent, the Wind Tunnel simulator, the fake AWS server, and the demo,
// each as its own OS process (see docs/decisions/DR-0001).
package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/buildflow-dev/buildflow/internal/version"
)

func main() {
	root := &cobra.Command{
		Use:           "buildflow",
		Short:         "Buildflow: a CI/CD-first autoscaler",
		SilenceUsage:  true,
		SilenceErrors: true,
	}

	root.AddCommand(newSimCmd())
	root.AddCommand(newDemoCmd())
	root.AddCommand(newFakeAWSCmd())
	root.AddCommand(newBrainCmd())
	root.AddCommand(newWorldSimCmd())
	root.AddCommand(newShadowCmd())
	root.AddCommand(&cobra.Command{
		Use:   "version",
		Short: "Print the buildflow version",
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintln(cmd.OutOrStdout(), version.Version)
			return err
		},
	})

	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "buildflow:", err)
		os.Exit(1)
	}
}
