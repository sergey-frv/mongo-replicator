// panel-demo is the status panel of mongo-replicator on mock data, without clusters: start,
// catch-up with a lag of more than a day and a slow tail from second 30, a steady stream from
// second 90, a retry at second 100, DDL and WARN above the panel. The panel, the choice of input
// and the keys are the same as in mongo-replicator: Ctrl+C is a stop with a final frame, Ctrl+Z is
// suspension (fg to continue), Ctrl+\ is a goroutine dump, other keys are ignored.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"golang.org/x/term"

	"github.com/sergey-frv/mongo-replicator/internal/panel"
)

func main() {
	if !term.IsTerminal(int(os.Stdout.Fd())) { //nolint:gosec // the stdout descriptor fits into int
		fmt.Fprintln(os.Stderr, "panel-demo: stdout is not a terminal, the panel is not needed")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	demo := newSim(time.Now())
	in, closeIn := panel.Input(os.Stdin)
	panel.ClearScreen(os.Stdout)
	console, stopP, killP := panel.Start(demo.status, os.Stdout, in, panel.SignalSelf)
	log.Logger = zerolog.New(zerolog.ConsoleWriter{Out: console, TimeFormat: "15:04:05"}).
		With().Timestamp().Logger()
	// a panic in the main goroutine will not leave the terminal under the panel
	defer func() {
		if rec := recover(); rec != nil {
			killP()
			closeIn()
			panic(rec)
		}
	}()
	if in == nil {
		log.Warn().Msg("keyboard is not read: no input terminal in the foreground")
	}

	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			demo.stopped()
			stopP()
			closeIn()
			fmt.Printf("stopped by signal; applied %d (demo)\n", demo.status().Applied)
			return
		case now := <-t.C:
			// WARN comes after step: step holds the mutex that the panel needs
			for _, w := range demo.step(now) {
				log.Warn().Msg(w)
			}
		}
	}
}
