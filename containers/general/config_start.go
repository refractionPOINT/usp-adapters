package main

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/refractionPOINT/go-limacharlie/limacharlie"
)

// confWatcher delivers the config of a cloud-managed adapter and its updates.
type confWatcher interface {
	Close() error
	WatchForChanges(period time.Duration, cb func(data map[string]interface{})) error
}

// newConfWatcherFunc connects to the cloud config of (oid, confGUID) and
// returns the watcher with the config as it is now.
type newConfWatcherFunc func(oid, confGUID string) (confWatcher, map[string]interface{}, error)

// runAdapterFunc starts an adapter of type method with configuration c.
type runAdapterFunc func(method string, c Configuration, showConfig bool) (USPClient, chan struct{}, error)

// confUpdatePeriod is how often the cloud config is checked for changes.
const confUpdatePeriod = 1 * time.Minute

// configStarter starts the adapter of each config to run, with the
// dependencies it needs injected.
type configStarter struct {
	set        *adapterSet
	newWatcher newConfWatcherFunc
	run        runAdapterFunc
	// hideConfig leaves out the config of an adapter that is not managed
	// from LimaCharlie. A cloud-managed one has its own show_config.
	hideConfig bool
}

// runUntilStopped starts the adapter of every config, calls onStarted, and
// runs them until stop is closed or one of them stops on its own. It closes
// them all before it returns. The error is that of an adapter that did not
// start.
func (s *configStarter) runUntilStopped(cliMethod string, configs []*Configuration, stop <-chan struct{}, onStarted func()) error {
	for _, config := range configs {
		if err := s.startConfig(cliMethod, config); err != nil {
			_ = s.set.closeAll() // logs its errors
			return err
		}
	}
	onStarted()
	select {
	case <-stop:
	case <-s.set.chStopped:
		log("client stopped")
	}
	_ = s.set.closeAll()
	return nil
}

// startConfig starts the adapter of one config. cliMethod is the adapter
// type given on the command line: it applies to a config that is not managed
// from LimaCharlie. A cloud-managed config takes its adapter type from the
// cloud config instead, and that must not change the type of the configs
// started after it, which is why the type is local to this call.
//
// A cloud-managed config is applied to the local config as it is now (kept
// so every later update applies to the same base), the adapter is started
// with the result, and the updates are watched in the background.
func (s *configStarter) startConfig(cliMethod string, config *Configuration) error {
	adapterMethod := cliMethod
	showConfig := !s.hideConfig
	var watcher confWatcher
	var localConfig []byte
	if config.Cloud.ConfGUID != "" && config.Cloud.OID != "" {
		// Every cloud config update applies to the local config as it
		// is now, before the first cloud config is applied to it.
		var err error
		if localConfig, err = json.Marshal(config); err != nil {
			logError("error encoding local config, cloud config updates will apply to an empty config: %v", err)
			localConfig = nil
		}
		var confData map[string]interface{}
		watcher, confData, err = s.newWatcher(config.Cloud.OID, config.Cloud.ConfGUID)
		if err != nil {
			logError("error creating conf update client: %v", err)
			return fmt.Errorf("creating conf update client: %w", err)
		}
		// Use this new config to run the adapter.
		if err := limacharlie.Dict(confData).UnMarshalToStruct(config); err != nil {
			logError("error unmarshalling conf update: %v", err)
			return fmt.Errorf("unmarshalling conf update: %w", err)
		}
		adapterMethod = config.SensorType
		showConfig = config.Cloud.ShowConfig
	}

	log("starting adapter: %s", adapterMethod)
	client, chRunning, err := s.run(adapterMethod, *config, showConfig)
	if err != nil {
		logError("error running adapter: %v", err)
		return fmt.Errorf("running adapter: %w", err)
	}
	running := s.set.track(client, chRunning)
	if watcher != nil {
		log("watching for conf updates")
		start := func(m string, c Configuration) (USPClient, chan struct{}, error) {
			return s.run(m, c, c.Cloud.ShowConfig)
		}
		reloader := newCloudReloader(s.set, start, newCloudConfigDecoder(localConfig), running, adapterMethod, *config)
		go func() {
			defer watcher.Close()

			if err := watcher.WatchForChanges(confUpdatePeriod, reloader.apply); err != nil {
				logError("error watching for conf updates: %v", err)
			}
		}()
	}
	return nil
}
