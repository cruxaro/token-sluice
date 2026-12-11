package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"text/tabwriter"

	"github.com/orivstelq/token-sluice"
)

const usage = `Usage:
  token-sluice replay   [-policy fifo|aging] [-json] WORKLOAD
  token-sluice compare  [-json] WORKLOAD
  token-sluice inspect  [-policy fifo|aging] [-request ID] WORKLOAD

A workload path of - reads JSON from standard input.
inspect reconstructs the trace for that workload and displays event decisions.`

func main() {
	status, err := run(context.Background(), os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "token-sluice:", err)
	}
	os.Exit(status)
}

func run(ctx context.Context, args []string, in io.Reader, out, stderr io.Writer) (int, error) {
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		_, err := fmt.Fprintln(out, usage)
		return status(err), err
	}
	cmd := args[0]
	if cmd == "--version" || cmd == "version" {
		_, err := fmt.Fprintln(out, "token-sluice 0.1.0")
		return status(err), err
	}
	if cmd != "replay" && cmd != "compare" && cmd != "inspect" {
		return 2, errors.New("expected replay, compare or inspect")
	}
	flags := flag.NewFlagSet(cmd, flag.ContinueOnError)
	flags.SetOutput(stderr)
	policy, request := string(sluice.FIFO), ""
	var asJSON bool
	if cmd != "compare" {
		flags.StringVar(&policy, "policy", policy, "fifo or aging admission and scheduling")
	}
	if cmd == "inspect" {
		flags.StringVar(&request, "request", "", "one request ID, or all events if omitted")
	} else {
		flags.BoolVar(&asJSON, "json", false, "write versioned JSON")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, nil
		}
		return 2, err
	}
	if flags.NArg() != 1 {
		return 2, errors.New("expected one workload path")
	}
	work, err := load(flags.Arg(0), in)
	if err != nil {
		return 2, err
	}
	policies := []sluice.Policy{sluice.Policy(policy)}
	if cmd == "compare" {
		policies = []sluice.Policy{sluice.FIFO, sluice.Aging}
	}
	var results []sluice.Report
	var limitReached bool
	for _, p := range policies {
		result, err := sluice.Run(ctx, work, p)
		if err != nil {
			return 2, err
		}
		results = append(results, result)
		limitReached = limitReached || result.TickLimitReached
	}
	switch {
	case cmd == "inspect":
		err = inspect(out, results[0], request)
	case asJSON && cmd == "replay":
		err = encode(out, results[0])
	case asJSON:
		err = encode(out, results)
	default:
		err = table(out, results)
	}
	if err != nil {
		return status(err), err
	}
	if limitReached {
		return 3, nil
	}
	return 0, nil
}

func status(err error) int {
	if err != nil {
		return 2
	}
	return 0
}

func encode(out io.Writer, report any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

func load(path string, in io.Reader) (sluice.Workload, error) {
	if path == "-" {
		return sluice.ReadWorkload(in)
	}
	metadata, err := os.Stat(path)
	if err != nil {
		return sluice.Workload{}, err
	}
	if !metadata.Mode().IsRegular() {
		return sluice.Workload{}, errors.New("workload path must be a regular file or -")
	}
	file, err := os.Open(path)
	if err != nil {
		return sluice.Workload{}, err
	}
	defer file.Close()
	return sluice.ReadWorkload(file)
}

func p95(d *sluice.Distribution) string {
	if d == nil {
		return "—"
	}
	return fmt.Sprint(d.P95)
}

func table(out io.Writer, reports []sluice.Report) error {
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "POLICY\tTICKS\tDONE\tCANCELED\tREJECTED\tUNFINISHED\tPEAK PAGES\tPREEMPTIONS\tRECOMPUTED\tP95 FIRST\tP95 DONE")
	for _, report := range reports {
		s := report.Summary
		fmt.Fprintf(w, "%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\n",
			report.Policy, s.ElapsedTicks, s.Finished, s.Canceled, s.Rejected, s.Unfinished,
			s.PeakPages, s.Preemptions, s.RecomputeTokens, p95(s.FirstTokenTicks), p95(s.CompletionTicks))
	}
	return w.Flush()
}

func inspect(out io.Writer, report sluice.Report, id string) error {
	if id != "" {
		var found bool
		for _, job := range report.Requests {
			if job.ID == id {
				if _, err := fmt.Fprintf(out, "%s  %s  produced=%d/%d  retained_pages=%v\n",
					job.ID, job.Phase, job.Produced, job.Requested, job.Pages); err != nil {
					return err
				}
				found = true
				break
			}
		}
		if !found {
			return errors.New("request ID is absent")
		}
	}
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "TICK\tREQUEST\tACTION\tTOKENS\tPAGES ±\tPAGES USED\tREASON")
	for _, e := range report.Events {
		if id == "" || id == e.Request {
			fmt.Fprintf(w, "%d\t%s\t%s\t%d\t+%d/-%d\t%d\t%s\n",
				e.Tick, e.Request, e.Action, e.Tokens, e.PagesAdded, e.PagesFreed, e.PagesUsed, e.Reason)
		}
	}
	if report.EventsDropped != 0 {
		fmt.Fprintf(w, "%d additional trace events omitted by event limit.\n", report.EventsDropped)
	}
	return w.Flush()
}
