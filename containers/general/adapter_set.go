package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/refractionPOINT/go-limacharlie/limacharlie"
)

// trackedAdapter is one running adapter instance.
type trackedAdapter struct {
	client    USPClient
	chRunning chan struct{}
	// watchDone is closed once the stop of this instance has been handled
	// (reported to the process or ignored as a controlled stop).
	watchDone chan struct{}
}

// adapterSet holds the adapters the process runs. Shutdown closes every
// adapter in it, and an adapter in it that stops on its own makes the process
// exit, so a supervisor can restart it.
type adapterSet struct {
	// swap serializes cloud config reloads with each other and with
	// shutdown: a reload is never half done when shutdown closes the set.
	swap sync.Mutex

	mu      sync.Mutex
	running map[*trackedAdapter]struct{}
	closing bool

	// chStopped receives when an adapter of the set stopped without
	// being asked to.
	chStopped chan struct{}
}

func newAdapterSet() *adapterSet {
	return &adapterSet{
		running:   map[*trackedAdapter]struct{}{},
		chStopped: make(chan struct{}, 1),
	}
}

// notifyStopped tells the process that it has an adapter that is no longer
// running.
func (s *adapterSet) notifyStopped() {
	select {
	case s.chStopped <- struct{}{}:
	default:
		// The process already has a pending notification.
	}
}

// track adds a running adapter to the set and watches for it to stop.
func (s *adapterSet) track(client USPClient, chRunning chan struct{}) *trackedAdapter {
	t := &trackedAdapter{
		client:    client,
		chRunning: chRunning,
		watchDone: make(chan struct{}),
	}
	s.mu.Lock()
	isClosing := s.closing
	if !isClosing {
		s.running[t] = struct{}{}
	}
	s.mu.Unlock()
	if isClosing {
		// Shutdown already closed the set: do not leave this one running.
		if err := client.Close(); err != nil {
			logError("error closing client: %v", err)
		}
		close(t.watchDone)
		return t
	}

	go func() {
		defer close(t.watchDone)
		<-chRunning
		// An adapter that is no longer in the set was stopped on purpose
		// (reload or shutdown).
		s.mu.Lock()
		_, isTracked := s.running[t]
		isUnexpected := isTracked && !s.closing
		s.mu.Unlock()
		if isUnexpected {
			s.notifyStopped()
		}
	}()
	return t
}

// untrack removes an adapter from the set before it is stopped on purpose.
// It returns false when the adapter is not in the set or the set is closing,
// in which case the caller must not touch the adapter.
func (s *adapterSet) untrack(t *trackedAdapter) bool {
	if t == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	if _, ok := s.running[t]; !ok {
		return false
	}
	delete(s.running, t)
	return true
}

// closeAll closes every adapter in the set. It waits for a reload in
// progress, so the adapter that reload starts is closed too, and no reload
// runs after it.
func (s *adapterSet) closeAll() error {
	s.swap.Lock()
	defer s.swap.Unlock()

	s.mu.Lock()
	s.closing = true
	toClose := make([]*trackedAdapter, 0, len(s.running))
	for t := range s.running {
		toClose = append(toClose, t)
	}
	s.running = map[*trackedAdapter]struct{}{}
	s.mu.Unlock()

	var errs []error
	for _, t := range toClose {
		if err := t.client.Close(); err != nil {
			logError("error closing client: %v", err)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// startAdapterFunc starts an adapter of type method with configuration c.
type startAdapterFunc func(method string, c Configuration) (USPClient, chan struct{}, error)

// decodeConfigFunc turns a config pushed from LimaCharlie into the
// configuration to run.
type decodeConfigFunc func(data map[string]interface{}) (Configuration, error)

// newCloudConfigDecoder returns a decoder that applies each cloud config
// to a fresh copy of the local configuration (the one given on the command
// line or in the file), the way the adapter does on startup. Nothing from a
// previous cloud config carries over, so a field removed in the cloud is
// removed from the running adapter too.
func newCloudConfigDecoder(localConfig []byte) decodeConfigFunc {
	return func(data map[string]interface{}) (Configuration, error) {
		c := Configuration{}
		if len(localConfig) != 0 {
			if err := json.Unmarshal(localConfig, &c); err != nil {
				return Configuration{}, fmt.Errorf("local config: %w", err)
			}
		}
		if err := limacharlie.Dict(data).UnMarshalToStruct(&c); err != nil {
			return Configuration{}, err
		}
		return c, nil
	}
}

// cloudReloader replaces the adapter of a cloud-managed config when its
// config changes in LimaCharlie.
//
// apply is called from a single goroutine (the config watcher), and the
// fields below are only used by it, under the set's swap lock.
type cloudReloader struct {
	set    *adapterSet
	start  startAdapterFunc
	decode decodeConfigFunc

	// The adapter running now, and the type and config it runs. When the
	// adapter is replaced, this is the last config that started.
	current *trackedAdapter
	method  string
	config  Configuration
}

func newCloudReloader(set *adapterSet, start startAdapterFunc, decode decodeConfigFunc, current *trackedAdapter, method string, config Configuration) *cloudReloader {
	return &cloudReloader{
		set:     set,
		start:   start,
		decode:  decode,
		current: current,
		method:  method,
		config:  config,
	}
}

// apply replaces the running adapter with one that runs the config data.
//
// A config that cannot be decoded is refused and the running adapter keeps
// going. A config that decodes but whose adapter does not start is
// refused too: the adapter is restarted with the previous config. The old
// adapter must stop before the new one starts, since both may need the same
// resource (a listening port, for example).
func (r *cloudReloader) apply(data map[string]interface{}) {
	newConfig, err := r.decode(data)
	if err != nil {
		logError("cloud config update refused, the adapter keeps its current config: error decoding config: %v", err)
		return
	}
	newMethod := newConfig.SensorType

	r.set.swap.Lock()
	defer r.set.swap.Unlock()

	if !r.set.untrack(r.current) {
		logError("cloud config update not applied: the adapter is shutting down or no longer running")
		return
	}

	log("stopping previous adapter")
	if err := r.current.client.Close(); err != nil {
		logError("error closing client: %v", err)
	}
	// Wait for the client to be closed.
	<-r.current.chRunning
	r.current = nil

	log("starting new adapter: %s", newMethod)
	client, chRunning, err := r.start(newMethod, newConfig)
	if err == nil {
		r.current = r.set.track(client, chRunning)
		r.method = newMethod
		r.config = newConfig
		log("cloud config update applied")
		return
	}
	logError("cloud config update refused, error starting adapter %s: %v", newMethod, err)

	log("restarting adapter with the previous config: %s", r.method)
	client, chRunning, err = r.start(r.method, r.config)
	if err != nil {
		logError("error restarting adapter with the previous config, exiting: %v", err)
		// Same as an adapter that stops on its own: the process exits.
		r.set.notifyStopped()
		return
	}
	r.current = r.set.track(client, chRunning)
	log("adapter restarted with the previous config")
}
