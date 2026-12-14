//go:build windows || darwin || linux || solaris || netbsd || openbsd || freebsd
// +build windows darwin linux solaris netbsd openbsd freebsd

package usp_k8s_pods

import (
	"fmt"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/refractionPOINT/go-uspclient"

	"github.com/fsnotify/fsnotify"
	"github.com/nxadm/tail"
)

var k8sPodPattern = regexp.MustCompile(".+/(.+)_(.+)_(.+)")

// The kubelet writes a container's output to <restart count>.log; rotated
// copies get a timestamp suffix and may be compressed.
var containerLogPattern = regexp.MustCompile(`^[0-9]+\.log$`)

// restartNumber returns N for a container log named N.log.
func restartNumber(name string) (int, bool) {
	if !containerLogPattern.MatchString(name) {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimSuffix(name, ".log"))
	if err != nil {
		return 0, false
	}
	return n, true
}

type K8sLogProcessor struct {
	options   uspclient.ClientOptions
	root      string
	rtOptions runtimeOptions

	wg     sync.WaitGroup
	chStop chan struct{}

	rootWatcher *fsnotify.Watcher

	chNewFiles chan k8sFileMtd

	chLines chan K8sLogLine
}

type k8sFileMtd struct {
	FileName            string    `json:"file_name" msgpack:"file_name"`
	IsProcessEntireFile bool      `json:"-" msgpack:"-"`
	Entity              K8sEntity `json:"entity" msgpack:"entity"`
}

type K8sEntity struct {
	Namespace     string `json:"namespace" msgpack:"namespace"`
	PodName       string `json:"pod_name" msgpack:"pod_name"`
	PodID         string `json:"pod_id" msgpack:"pod_id"`
	ContainerName string `json:"container_name" msgpack:"container_name"`
}

type K8sLogLine struct {
	Entity K8sEntity `json:"entity" msgpack:"entity"`
	Line   string    `json:"line" msgpack:"line"`
}

func NewK8sLogProcessor(root string, cOpt uspclient.ClientOptions, rtOptions runtimeOptions) (*K8sLogProcessor, error) {
	klp := &K8sLogProcessor{
		options:    cOpt,
		root:       root,
		chStop:     make(chan struct{}),
		chNewFiles: make(chan k8sFileMtd),
		chLines:    make(chan K8sLogLine),
		rtOptions:  rtOptions,
	}

	w, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("fsnotify.NewWatcher(): %v", err)
	}
	klp.rootWatcher = w
	klp.options.DebugLog("k8s root watcher created: " + root)
	if err := klp.rootWatcher.Add(root); err != nil {
		return nil, fmt.Errorf("rootWatcher.Add(): %v", err)
	}
	klp.wg.Add(1)
	go klp.watchForPods()

	return klp, nil
}

func (klp *K8sLogProcessor) Lines() chan K8sLogLine {
	return klp.chLines
}

func (klp *K8sLogProcessor) Close() error {
	close(klp.chStop)
	klp.wg.Wait()
	klp.rootWatcher.Close()
	close(klp.chLines)
	return nil
}

func (klp *K8sLogProcessor) watchForPods() {
	defer klp.wg.Done()
	defer klp.options.DebugLog("k8s root watcher stopped")

	// Pods that already have a watcher. The root watch is added before this
	// scan, so a pod created during startup is both listed here and reported
	// by a Create event; without this set it would get two watchers and every
	// line would be shipped twice.
	running := map[string]struct{}{}

	// Initialize all pods already present.
	if files, err := os.ReadDir(klp.root); err == nil {
		for _, file := range files {
			if !file.IsDir() {
				continue
			}
			podPath := path.Join(klp.root, file.Name())
			if _, ok := running[podPath]; ok {
				continue
			}
			components := k8sPodPattern.FindStringSubmatch(podPath)
			if len(components) != 4 {
				klp.options.DebugLog("k8s existing pod name does not match pattern: " + podPath)
				continue
			}
			mtd := k8sFileMtd{
				FileName: podPath,
				Entity: K8sEntity{
					Namespace: components[1],
					PodName:   components[2],
					PodID:     components[3],
				},
			}
			if mtd.Entity.Namespace == "" || mtd.Entity.PodName == "" || mtd.Entity.PodID == "" {
				klp.options.DebugLog("k8s existing pod name does not match pattern: " + podPath)
				continue
			}

			// If user-supplied filters were supplied, apply them here.
			if klp.rtOptions.includePods != nil && !klp.rtOptions.includePods.MatchString(mtd.Entity.PodName) {
				continue
			}
			if klp.rtOptions.excludePods != nil && klp.rtOptions.excludePods.MatchString(mtd.Entity.PodName) {
				continue
			}

			running[podPath] = struct{}{}
			klp.wg.Add(1)
			go klp.watchPod(mtd)
		}
	}

	for {
		select {
		case event, ok := <-klp.rootWatcher.Events:
			if !ok {
				return
			}
			if event.Op&(fsnotify.Remove|fsnotify.Rename) != 0 {
				// The pod's own watcher stops when its directory goes away.
				delete(running, event.Name)
				continue
			}
			if event.Op != fsnotify.Create {
				continue
			}
			if _, ok := running[event.Name]; ok {
				continue
			}
			components := k8sPodPattern.FindStringSubmatch(event.Name)
			if len(components) != 4 {
				klp.options.DebugLog("k8s pod name does not match pattern: " + event.Name)
				continue
			}
			mtd := k8sFileMtd{
				FileName: event.Name,
				Entity: K8sEntity{
					Namespace: components[1],
					PodName:   components[2],
					PodID:     components[3],
				},
			}
			if mtd.Entity.Namespace == "" || mtd.Entity.PodName == "" || mtd.Entity.PodID == "" {
				klp.options.DebugLog("k8s pod name does not match pattern: " + event.Name)
				continue
			}

			// If user-supplied filters were supplied, apply them here.
			if klp.rtOptions.includePods != nil && !klp.rtOptions.includePods.MatchString(mtd.Entity.PodName) {
				continue
			}
			if klp.rtOptions.excludePods != nil && klp.rtOptions.excludePods.MatchString(mtd.Entity.PodName) {
				continue
			}

			running[event.Name] = struct{}{}
			klp.wg.Add(1)
			go klp.watchPod(mtd)
		case err, ok := <-klp.rootWatcher.Errors:
			if !ok {
				return
			}
			klp.options.DebugLog("k8s root watcher error: " + err.Error())
			klp.options.OnError(fmt.Errorf("error watching root %s: %v", klp.root, err))
		case <-klp.chStop:
			klp.options.DebugLog("k8s root watcher stopping")
			return
		}
	}
}

func (klp *K8sLogProcessor) watchPod(mtd k8sFileMtd) {
	defer klp.wg.Done()
	defer klp.options.DebugLog("k8s pod watcher stopped: " + mtd.FileName)

	klp.options.DebugLog("k8s pod watcher started: " + mtd.FileName)

	w, err := fsnotify.NewWatcher()
	if err != nil {
		klp.options.OnError(fmt.Errorf("error watching pod %s: %v", mtd.FileName, err))
		return
	}
	defer w.Close()
	if err := w.Add(mtd.FileName); err != nil {
		klp.options.OnError(fmt.Errorf("error adding pod watch %s: %v", mtd.FileName, err))
		return
	}

	running := map[string]chan struct{}{}
	defer func() {
		klp.options.DebugLog("signaling containers to stop: " + mtd.FileName)
		for _, ch := range running {
			close(ch)
		}
	}()

	// Initialize all containers already present.
	if files, err := os.ReadDir(mtd.FileName); err == nil {
		for _, file := range files {
			if !file.IsDir() {
				continue
			}
			containerPath := path.Join(mtd.FileName, file.Name())
			if _, ok := running[containerPath]; ok {
				continue
			}
			nameComponents := strings.Split(file.Name(), "/")
			newMtd := mtd
			newMtd.FileName = containerPath
			newMtd.Entity.ContainerName = nameComponents[len(nameComponents)-1]

			running[containerPath] = make(chan struct{})
			klp.wg.Add(1)
			go klp.watchContainer(newMtd, running[containerPath])
		}
	}

	for {
		select {
		case event, ok := <-w.Events:
			if !ok {
				return
			}
			containerPath := event.Name

			if event.Op == fsnotify.Remove {
				if event.Name == mtd.FileName {
					klp.options.DebugLog("k8s pod watcher stopping")
					return
				}
				// Only containers we watch have a stop channel; anything
				// else in the pod directory has nothing to stop.
				if ch, ok := running[containerPath]; ok {
					klp.options.DebugLog("k8s container removed: " + containerPath)
					close(ch)
					delete(running, containerPath)
				}
				continue
			}
			if event.Op != fsnotify.Create {
				continue
			}

			// There could be a race condition with init, ignore.
			if _, ok := running[containerPath]; ok {
				continue
			}

			// Containers are directories; anything else in the pod
			// directory (or an entry already gone) has no logs to tail.
			if fi, err := os.Stat(containerPath); err != nil || !fi.IsDir() {
				continue
			}

			nameComponents := strings.Split(event.Name, "/")
			newMtd := mtd
			newMtd.FileName = containerPath
			newMtd.Entity.ContainerName = nameComponents[len(nameComponents)-1]

			running[containerPath] = make(chan struct{})
			klp.wg.Add(1)
			go klp.watchContainer(newMtd, running[containerPath])
		case err, ok := <-w.Errors:
			if !ok {
				klp.options.DebugLog("k8s pod watcher stopping")
				return
			}
			klp.options.OnError(fmt.Errorf("error from pod watch %s: %v", mtd.FileName, err))
		case <-klp.chStop:
			klp.options.DebugLog("k8s pod watcher stopping")
			return
		}
	}
}

func (klp *K8sLogProcessor) watchContainer(mtd k8sFileMtd, chStop chan struct{}) {
	defer klp.wg.Done()
	defer klp.options.DebugLog("k8s container watcher stopped: " + mtd.FileName)

	klp.options.DebugLog("k8s container watcher started: " + mtd.FileName)

	w, err := fsnotify.NewWatcher()
	if err != nil {
		klp.options.OnError(fmt.Errorf("error watching container %s: %v", mtd.FileName, err))
		return
	}
	defer w.Close()
	if err := w.Add(mtd.FileName); err != nil {
		klp.options.OnError(fmt.Errorf("error adding container watch %s: %v", mtd.FileName, err))
		return
	}

	var curFile *tail.Tail
	currentLog := ""
	// Restart number of currentLog; -1 when no log is tailed.
	currentNum := -1

	// If logs are already present, start tailing the latest: the one of
	// the latest container restart.
	if files, err := os.ReadDir(mtd.FileName); err == nil {
		latestLog := ""
		latestNum := -1
		for _, file := range files {
			if file.IsDir() {
				continue
			}
			if n, ok := restartNumber(file.Name()); ok && n > latestNum {
				latestLog = file.Name()
				latestNum = n
			}
		}
		if latestLog != "" {
			klp.options.DebugLog("k8s container log priming: " + path.Join(mtd.FileName, latestLog))
			newMtd := mtd
			logPath := path.Join(mtd.FileName, latestLog)
			newMtd.FileName = logPath

			curFile, err = tail.TailFile(logPath, tail.Config{
				Follow:        true,
				ReOpen:        true,
				MustExist:     true,
				CompleteLines: true,
			})
			if err != nil {
				klp.options.OnError(fmt.Errorf("error tailing %s: %v", logPath, err))
			} else {
				klp.wg.Add(1)
				go klp.processFile(newMtd, curFile)
				currentLog = logPath
				currentNum = latestNum
			}
		}
	}

	for {
		select {
		case event, ok := <-w.Events:
			if !ok {
				klp.options.DebugLog("k8s container watcher stopping: " + mtd.FileName)
				return
			}
			logPath := event.Name

			// Removals need nothing here. The kubelet deletes older logs
			// (previous restarts, rotated copies) while the current one
			// keeps growing. The current log's tail follows its own file
			// being deleted and created again, and stops when a later
			// restart's log appears or the container goes away.
			if event.Op != fsnotify.Create {
				continue
			}

			// Rotation renames N.log to N.log.<timestamp> (later gzipped)
			// and recreates N.log, which the running tail reopens by
			// itself. The rotated copies hold lines already shipped.
			num, ok := restartNumber(path.Base(logPath))
			if !ok {
				continue
			}

			// If this is already the log we're tracking, it's likely
			// a race condition with init.
			if logPath == currentLog {
				continue
			}

			// Only a later restart replaces the current log. A Create
			// for an older one can arrive late (the container restarted
			// while this watcher was starting); switching to it would
			// stop reading the log that is being written.
			if curFile != nil && num <= currentNum {
				continue
			}

			// If a tail is currently running, it likely means that
			// the log is cycling. A stopped tail releases its own watch;
			// calling Cleanup as well can remove the watch of a later
			// tail on the same path.
			if curFile != nil {
				klp.options.DebugLog("k8s log cycled: " + logPath)
				curFile.StopAtEOF()
			}

			newMtd := mtd
			newMtd.FileName = logPath

			curFile, err = tail.TailFile(logPath, tail.Config{
				Follow:        true,
				ReOpen:        true,
				MustExist:     true,
				CompleteLines: true,
			})
			if err != nil {
				klp.options.OnError(fmt.Errorf("error tailing log %s: %v", logPath, err))
				curFile = nil
				currentLog = ""
				currentNum = -1
				continue
			}

			currentLog = logPath
			currentNum = num
			klp.wg.Add(1)
			go klp.processFile(newMtd, curFile)
		case err, ok := <-w.Errors:
			if !ok {
				klp.options.DebugLog("k8s container watcher stopping: " + mtd.FileName)
				return
			}
			klp.options.OnError(fmt.Errorf("error from container watch %s: %v", mtd.FileName, err))
		case <-chStop:
			klp.options.DebugLog("k8s container watcher stopping: " + mtd.FileName)
			if curFile != nil {
				curFile.StopAtEOF()
			}
			return
		}
	}
}

func (klp *K8sLogProcessor) processFile(mtd k8sFileMtd, file *tail.Tail) {
	defer klp.wg.Done()
	defer klp.options.DebugLog("k8s processing file done: " + mtd.FileName)

	klp.options.DebugLog("k8s processing file started: " + mtd.FileName)

	for line := range file.Lines {
		if line.Err != nil {
			klp.options.OnError(line.Err)
			return
		}
		klp.chLines <- K8sLogLine{
			Entity: mtd.Entity,
			Line:   line.Text,
		}
	}
}
