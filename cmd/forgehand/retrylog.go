package main

import "github.com/hashicorp/go-hclog"

// retryLogger moves the two lines that the libraries log at every start of a
// plugin to debug, where they would repeat at every retry. The second reads
// like a crash. A plugin that does crash is logged as an error, which stays.
type retryLogger struct{ hclog.Logger }

func (l retryLogger) With(args ...any) hclog.Logger { return retryLogger{l.Logger.With(args...)} }

func (l retryLogger) Named(name string) hclog.Logger { return retryLogger{l.Logger.Named(name)} }

func (l retryLogger) Info(msg string, args ...any) {
	switch msg {
	case "instance rate limiting", "plugin process exited":
		l.Debug(msg, args...)
	default:
		l.Logger.Info(msg, args...)
	}
}
