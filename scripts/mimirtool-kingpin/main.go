// Dumps the kingpin model of mimirtool (cmd/mimirtool/main.go) as JSON for the Rust port.
// Built inside .ref/mimir by scripts/mimirtool-kingpin/gen.sh.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"time"
	"unsafe"

	"github.com/alecthomas/kingpin/v2"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/grafana/mimir/pkg/mimirtool/commands"
)

type flag struct {
	Name        string   `json:"name"`
	Help        string   `json:"help"`
	Short       string   `json:"short,omitempty"`
	Default     []string `json:"default,omitempty"`
	Envar       string   `json:"envar,omitempty"`
	PlaceHolder string   `json:"placeholder,omitempty"`
	Required    bool     `json:"required,omitempty"`
	Hidden      bool     `json:"hidden,omitempty"`
	Bool        bool     `json:"bool,omitempty"`
	Cumulative  bool     `json:"cumulative,omitempty"`
	Type        string   `json:"type"`
	Enum        []string `json:"enum,omitempty"`
	Stat        string   `json:"stat,omitempty"`
}

type arg struct {
	Name        string   `json:"name"`
	Help        string   `json:"help"`
	Default     []string `json:"default,omitempty"`
	Envar       string   `json:"envar,omitempty"`
	PlaceHolder string   `json:"placeholder,omitempty"`
	Required    bool     `json:"required,omitempty"`
	Hidden      bool     `json:"hidden,omitempty"`
	Cumulative  bool     `json:"cumulative,omitempty"`
	Type        string   `json:"type"`
	Enum        []string `json:"enum,omitempty"`
	Stat        string   `json:"stat,omitempty"`
}

type cmd struct {
	Name     string   `json:"name"`
	Aliases  []string `json:"aliases,omitempty"`
	Help     string   `json:"help"`
	Hidden   bool     `json:"hidden,omitempty"`
	Default  bool     `json:"default,omitempty"`
	Flags    []flag   `json:"flags"`
	Args     []arg    `json:"args"`
	Commands []cmd    `json:"commands"`
}

func enumOptions(v kingpin.Value) []string {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Ptr || rv.Elem().Kind() != reflect.Struct {
		return nil
	}
	f := rv.Elem().FieldByName("options")
	if !f.IsValid() {
		return nil
	}
	f = reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem()
	if s, ok := f.Interface().([]string); ok {
		return s
	}
	return nil
}

type cumulative interface{ IsCumulative() bool }

// valueType reports the Go type of a kingpin value; accumulators report their element type.
func valueType(v kingpin.Value) string {
	t := fmt.Sprintf("%T", v)
	if t != "*kingpin.accumulator" {
		return t
	}
	rv := reflect.ValueOf(v).Elem()
	el := rv.FieldByName("element")
	el = reflect.NewAt(el.Type(), unsafe.Pointer(el.UnsafeAddr())).Elem()
	typ := rv.FieldByName("typ")
	typ = reflect.NewAt(typ.Type(), unsafe.Pointer(typ.UnsafeAddr())).Elem()
	elem := reflect.New(typ.Interface().(reflect.Type))
	out := el.Call([]reflect.Value{elem})[0].Interface()
	return "[]" + fmt.Sprintf("%T", out)
}

type fakeInfo struct{ dir bool }

func (f fakeInfo) Name() string       { return "x" }
func (f fakeInfo) Size() int64        { return 0 }
func (f fakeInfo) Mode() os.FileMode  { return 0 }
func (f fakeInfo) ModTime() time.Time { return time.Time{} }
func (f fakeInfo) IsDir() bool        { return f.dir }
func (f fakeInfo) Sys() interface{}   { return nil }

// statKind classifies kingpin ExistingFile ("file"), ExistingDir ("dir") and ExistingFileOrDir ("any").
func statKind(v kingpin.Value) string {
	rv := reflect.ValueOf(v)
	if fmt.Sprintf("%T", v) == "*kingpin.accumulator" {
		e := rv.Elem()
		el := e.FieldByName("element")
		el = reflect.NewAt(el.Type(), unsafe.Pointer(el.UnsafeAddr())).Elem()
		typ := e.FieldByName("typ")
		typ = reflect.NewAt(typ.Type(), unsafe.Pointer(typ.UnsafeAddr())).Elem()
		rv = el.Call([]reflect.Value{reflect.New(typ.Interface().(reflect.Type))})[0].Elem()
	}
	if rv.Kind() == reflect.Interface {
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Ptr || rv.Elem().Kind() != reflect.Struct {
		return ""
	}
	p := rv.Elem().FieldByName("predicate")
	if !p.IsValid() {
		return ""
	}
	p = reflect.NewAt(p.Type(), unsafe.Pointer(p.UnsafeAddr())).Elem()
	pred := p.Interface().(func(os.FileInfo) error)
	switch {
	case pred(fakeInfo{dir: true}) != nil:
		return "file"
	case pred(fakeInfo{dir: false}) != nil:
		return "dir"
	default:
		return "any"
	}
}

func flags(fs []*kingpin.FlagModel) []flag {
	out := []flag{}
	for _, f := range fs {
		fl := flag{Name: f.Name, Help: f.Help, Default: f.Default, Envar: f.Envar, PlaceHolder: f.PlaceHolder,
			Required: f.Required, Hidden: f.Hidden, Bool: f.IsBoolFlag(), Type: valueType(f.Value), Enum: enumOptions(f.Value), Stat: statKind(f.Value)}
		if f.Short != 0 {
			fl.Short = string(f.Short)
		}
		if c, ok := f.Value.(cumulative); ok {
			fl.Cumulative = c.IsCumulative()
		}
		out = append(out, fl)
	}
	return out
}

func args(as []*kingpin.ArgModel) []arg {
	out := []arg{}
	for _, a := range as {
		ar := arg{Name: a.Name, Help: a.Help, Default: a.Default, Envar: a.Envar, PlaceHolder: a.PlaceHolder,
			Required: a.Required, Hidden: a.Hidden, Type: valueType(a.Value), Enum: enumOptions(a.Value), Stat: statKind(a.Value)}
		if c, ok := a.Value.(cumulative); ok {
			ar.Cumulative = c.IsCumulative()
		}
		out = append(out, ar)
	}
	return out
}

func cmds(cs []*kingpin.CmdModel) []cmd {
	out := []cmd{}
	for _, c := range cs {
		out = append(out, cmd{Name: c.Name, Aliases: c.Aliases, Help: c.Help, Hidden: c.Hidden, Default: c.Default,
			Flags: flags(c.Flags), Args: args(c.Args), Commands: cmds(c.Commands)})
	}
	return out
}

func main() {
	var (
		aclCommand            commands.AccessControlCommand
		alertCommand          commands.AlertCommand
		alertmanagerCommand   commands.AlertmanagerCommand
		analyzeCommand        commands.AnalyzeCommand
		blocksCommand         commands.BlocksCommand
		bucketValidateCommand commands.BucketValidationCommand
		configCommand         commands.ConfigCommand
		loadgenCommand        commands.LoadgenCommand
		logConfig             commands.LoggerConfig
		partitionRingCommand  commands.PartitionRingCommand
		promQLCommand         commands.PromQLCommand
		pushGateway           commands.PushGatewayConfig
		remoteReadCommand     commands.RemoteReadCommand
		ruleCommand           commands.RuleCommand
		backfillCommand       commands.BackfillCommand
		runtimeConfigCommand  commands.RuntimeConfigCommand
		validateCommand       commands.ValidateCommand
	)
	app := kingpin.New("mimirtool", "A command-line tool to manage Mimir and GEM.")
	envVars := commands.NewEnvVarsWithPrefix("MIMIR")
	logConfig.Register(app, envVars)
	aclCommand.Register(app, envVars)
	alertCommand.Register(app, envVars, &logConfig, prometheus.DefaultRegisterer)
	alertmanagerCommand.Register(app, envVars, &logConfig)
	analyzeCommand.Register(app, envVars, &logConfig)
	backfillCommand.Register(app, envVars, &logConfig)
	blocksCommand.Register(app, envVars, &logConfig)
	bucketValidateCommand.Register(app, envVars, &logConfig)
	configCommand.Register(app, envVars)
	loadgenCommand.Register(app, envVars, &logConfig, prometheus.DefaultRegisterer)
	partitionRingCommand.Register(app, envVars, &logConfig)
	promQLCommand.Register(app, envVars)
	pushGateway.Register(app, envVars, &logConfig)
	remoteReadCommand.Register(app, envVars, &logConfig)
	ruleCommand.Register(app, envVars, &logConfig, prometheus.DefaultRegisterer)
	runtimeConfigCommand.Register(app)
	validateCommand.Register(app, envVars, &logConfig)
	app.Command("version", "Get the version of the mimirtool CLI")
	if _, err := app.ParseContext([]string{}); err != nil {
		panic(err)
	}
	m := app.Model()
	root := cmd{Name: m.Name, Help: m.Help, Flags: flags(m.Flags), Args: args(m.Args), Commands: cmds(m.Commands)}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", " ")
	if err := enc.Encode(root); err != nil {
		panic(err)
	}
}
