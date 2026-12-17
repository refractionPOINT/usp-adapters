package buildscripts

import (
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The release build signs the Windows and macOS adapters with the build's own
// service account. These checks keep a stored signing key from coming back
// and keep the build on its own account, which only it can sign with.

type releaseStep struct {
	ID        string   `yaml:"id"`
	Name      string   `yaml:"name"`
	SecretEnv []string `yaml:"secretEnv"`
	Env       []string `yaml:"env"`
	Args      []string `yaml:"args"`
	WaitFor   []string `yaml:"waitFor"`
}

type releaseBuild struct {
	Steps          []releaseStep `yaml:"steps"`
	ServiceAccount string        `yaml:"serviceAccount"`
	LogsBucket     string        `yaml:"logsBucket"`
	Options        struct {
		Logging string `yaml:"logging"`
	} `yaml:"options"`
	AvailableSecrets struct {
		SecretManager []struct {
			VersionName string `yaml:"versionName"`
			Env         string `yaml:"env"`
		} `yaml:"secretManager"`
	} `yaml:"availableSecrets"`
}

func loadReleaseBuild(t *testing.T) releaseBuild {
	t.Helper()
	data, err := os.ReadFile("../cloudbuild_release.yaml")
	if err != nil {
		t.Fatalf("reading cloudbuild_release.yaml: %v", err)
	}
	var b releaseBuild
	if err := yaml.Unmarshal(data, &b); err != nil {
		t.Fatalf("parsing cloudbuild_release.yaml: %v", err)
	}
	return b
}

func TestReleaseBuildSignsWithoutStoredKey(t *testing.T) {
	b := loadReleaseBuild(t)

	signSteps := map[string]bool{"sign-binaries": false, "sign-win64-legacy": false}
	for _, s := range b.Steps {
		if _, ok := signSteps[s.ID]; ok {
			signSteps[s.ID] = true
		}
		for _, e := range append(append([]string{}, s.SecretEnv...), s.Env...) {
			if strings.HasPrefix(e, "CODE_SIGNING_KEY") {
				t.Errorf("step %q is given CODE_SIGNING_KEY: signing must use the build's own account", s.ID)
			}
		}
		if strings.Contains(strings.Join(s.Args, " "), "--base64-key") {
			t.Errorf("step %q passes a signing key on the command line", s.ID)
		}
	}
	for id, found := range signSteps {
		if !found {
			t.Errorf("signing step %q not found", id)
		}
	}
	for _, sec := range b.AvailableSecrets.SecretManager {
		if sec.Env == "CODE_SIGNING_KEY" || strings.Contains(sec.VersionName, "/secrets/CODE_SIGNING_KEY/") {
			t.Errorf("availableSecrets still loads the signing key (%s)", sec.VersionName)
		}
	}
}

func TestReleaseBuildRunsAsItsOwnAccount(t *testing.T) {
	b := loadReleaseBuild(t)

	if !strings.Contains(b.ServiceAccount, "/serviceAccounts/usp-adapters-release@") {
		t.Errorf("serviceAccount = %q, want the dedicated usp-adapters-release account", b.ServiceAccount)
	}
	// Cloud Build refuses a user-specified service account whose logs would go
	// to the Google-owned default bucket.
	switch b.Options.Logging {
	case "CLOUD_LOGGING_ONLY":
	case "GCS_ONLY":
		if b.LogsBucket == "" {
			t.Errorf("options.logging is GCS_ONLY without a logsBucket")
		}
	default:
		t.Errorf("options.logging = %q, want CLOUD_LOGGING_ONLY (or GCS_ONLY with a logsBucket)", b.Options.Logging)
	}
}

// The steps a step waits on, by id. Without waitFor, Cloud Build waits on
// every earlier step; "-" means none.
func stepDeps(steps []releaseStep, i int) []string {
	if steps[i].WaitFor == nil {
		var ids []string
		for _, s := range steps[:i] {
			ids = append(ids, s.ID)
		}
		return ids
	}
	var ids []string
	for _, d := range steps[i].WaitFor {
		if d != "-" {
			ids = append(ids, d)
		}
	}
	return ids
}

// Every step that finishes before step i can start, directly or through
// other steps.
func stepsBefore(steps []releaseStep, i int) map[string]bool {
	index := map[string]int{}
	for j, s := range steps {
		index[s.ID] = j
	}
	before := map[string]bool{}
	var visit func(int)
	visit = func(j int) {
		for _, d := range stepDeps(steps, j) {
			k, ok := index[d]
			if !ok || before[d] {
				continue
			}
			before[d] = true
			visit(k)
		}
	}
	visit(i)
	return before
}

// Cloud Build only rejects a waitFor that names an unknown step when the
// build is submitted, which for this file is the release itself.
func TestReleaseBuildWaitForNamesKnownSteps(t *testing.T) {
	b := loadReleaseBuild(t)

	ids := map[string]bool{}
	for _, s := range b.Steps {
		if s.ID == "" {
			t.Errorf("step %q has no id", s.Name)
		}
		ids[s.ID] = true
	}
	for i, s := range b.Steps {
		for _, d := range stepDeps(b.Steps, i) {
			if !ids[d] {
				t.Errorf("step %q waits on unknown step %q", s.ID, d)
			}
		}
	}
}

// Nothing may be published until every step that can fail the release (all
// builds and both signing steps) has finished, so a late failure cannot leave
// a partial release. v1.32.53 had pushed its Docker images and connectivity
// binaries when signing failed.
func TestReleaseBuildPublishesOnlyAfterEveryBuildAndSigningStep(t *testing.T) {
	b := loadReleaseBuild(t)

	var mustFinish []string
	for _, s := range b.Steps {
		if strings.HasPrefix(s.ID, "build-") || strings.HasPrefix(s.ID, "sign-") {
			mustFinish = append(mustFinish, s.ID)
		}
	}
	published := 0
	for i, s := range b.Steps {
		if !strings.HasPrefix(s.ID, "copy-") {
			continue
		}
		published++
		before := stepsBefore(b.Steps, i)
		for _, id := range mustFinish {
			if !before[id] {
				t.Errorf("publish step %q can start before %q has finished", s.ID, id)
			}
		}
	}
	if published == 0 {
		t.Fatal("no copy-* publish steps found")
	}
}

// The Windows adapters get their version information and icon from a .syso
// that windows-resources generates. A Windows build that starts before it has
// finished links without it, silently.
func TestWindowsAdapterBuildsWaitForResources(t *testing.T) {
	b := loadReleaseBuild(t)

	found := map[string]bool{"windows-resources": false, "build-win64": false, "build-win64-legacy": false}
	for i, s := range b.Steps {
		if _, ok := found[s.ID]; !ok {
			continue
		}
		found[s.ID] = true
		if s.ID == "windows-resources" {
			if !strings.Contains(strings.Join(s.Args, " "), "windows_resources.sh $TAG_NAME") {
				t.Errorf("windows-resources does not stamp the release tag: %v", s.Args)
			}
			continue
		}
		if !stepsBefore(b.Steps, i)["windows-resources"] {
			t.Errorf("step %q does not wait for windows-resources", s.ID)
		}
	}
	for id, ok := range found {
		if !ok {
			t.Errorf("step %q not found", id)
		}
	}
}

// The macOS adapters get an embedded Info.plist from macos-infoplist, which
// rewrites their headers. That has to happen after they are built and before
// they are signed: done later, it would break the signature.
func TestMacOSInfoPlistIsEmbeddedBeforeSigning(t *testing.T) {
	b := loadReleaseBuild(t)

	plistStep, signStep := -1, -1
	for i, s := range b.Steps {
		switch s.ID {
		case "macos-infoplist":
			plistStep = i
		case "sign-binaries":
			signStep = i
		}
	}
	if plistStep < 0 || signStep < 0 {
		t.Fatalf("steps not found: macos-infoplist=%d sign-binaries=%d", plistStep, signStep)
	}
	args := strings.Join(b.Steps[plistStep].Args, " ")
	if !strings.Contains(args, "-version $TAG_NAME") {
		t.Errorf("macos-infoplist does not stamp the release tag: %s", args)
	}
	// It runs the tool on the build machine: a GOOS here would cross-compile
	// the tool itself.
	if len(b.Steps[plistStep].Env) != 0 {
		t.Errorf("macos-infoplist must not set a target platform: %v", b.Steps[plistStep].Env)
	}
	before := stepsBefore(b.Steps, plistStep)
	signed := strings.Join(b.Steps[signStep].Args, " ")
	for build, binary := range map[string]string{
		"build-macos64":    "lc_adapter_macos_64_$TAG_NAME",
		"build-macosarm64": "lc_adapter_macos_arm64_$TAG_NAME",
	} {
		if !before[build] {
			t.Errorf("macos-infoplist does not wait for %s", build)
		}
		if !strings.Contains(args, binary) {
			t.Errorf("macos-infoplist does not process %s", binary)
		}
		if !strings.Contains(signed, binary) {
			t.Errorf("sign-binaries does not sign %s", binary)
		}
	}
	if !stepsBefore(b.Steps, signStep)["macos-infoplist"] {
		t.Error("sign-binaries does not wait for macos-infoplist")
	}
}

// The zeek, zeek-extract and k8s-pods images take the adapter from the
// lc-adapter image of the same build. They used to download it from the public
// link, which points at an earlier release while the build runs: the images
// tagged v1.32.74 held the adapter 1.32.72.
func TestContainerImagesHoldTheAdapterOfTheirOwnRelease(t *testing.T) {
	b := loadReleaseBuild(t)

	const adapterImage = "refractionpoint/lc-adapter:$TAG_NAME"
	found := map[string]bool{"build-docker-general": false}
	dockerfiles := map[string]string{
		"build-docker-zeek":         "../containers/zeek/Dockerfile",
		"build-docker-zeek-extract": "../containers/zeek_extract/Dockerfile",
		"build-docker-k8s-pods":     "../containers/k8s_pods/Dockerfile",
	}
	for i, s := range b.Steps {
		args := strings.Join(s.Args, " ")
		if s.ID == "build-docker-general" {
			found[s.ID] = true
			if !strings.Contains(args, "-t "+adapterImage+" ") {
				t.Errorf("step %q does not tag %s", s.ID, adapterImage)
			}
			continue
		}
		file, ok := dockerfiles[s.ID]
		if !ok {
			continue
		}
		found[s.ID] = true
		if !strings.Contains(args, "--build-arg ADAPTER_IMAGE="+adapterImage+" ") {
			t.Errorf("step %q does not take the adapter from %s", s.ID, adapterImage)
		}
		if !stepsBefore(b.Steps, i)["build-docker-general"] {
			t.Errorf("step %q does not wait for build-docker-general", s.ID)
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		for _, want := range []string{"FROM ${ADAPTER_IMAGE} AS adapter\n", "COPY --from=adapter /general ./lc_adapter\n"} {
			if !strings.Contains(string(data), want) {
				t.Errorf("%s: missing %q", file, strings.TrimSpace(want))
			}
		}
		if strings.Contains(string(data), "downloads.limacharlie.io") {
			t.Errorf("%s downloads the adapter from the public link", file)
		}
	}
	for id := range dockerfiles {
		if !found[id] {
			t.Errorf("step %q not found", id)
		}
	}
	if !found["build-docker-general"] {
		t.Error(`step "build-docker-general" not found`)
	}
}

// Every build of the adapter that we ship or check carries the flags that
// keep it small (see the README's "Building" section). A build line added
// without them would ship a binary several times larger.
func TestAdapterBuildsCarrySizeFlags(t *testing.T) {
	for _, file := range []string{"../cloudbuild_release.yaml", "../cloudbuild_general.yaml"} {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		var b releaseBuild
		if err := yaml.Unmarshal(data, &b); err != nil {
			t.Fatalf("parsing %s: %v", file, err)
		}
		builds := 0
		for _, s := range b.Steps {
			if len(s.Args) < 2 || s.Args[0] != "go" || s.Args[1] != "build" {
				continue
			}
			builds++
			args := strings.Join(s.Args, " ")
			want := []string{"-trimpath", "-ldflags=-s -w"}
			if strings.HasSuffix(args, "./containers/general") && strings.Contains(args, "lc_adapter_") {
				want = append(want, "-tags=disable_grpc_modules")
			}
			for _, flag := range want {
				if !strings.Contains(args, flag) {
					t.Errorf("%s: step %q builds without %s", file, s.ID, flag)
				}
			}
			// The output name says which program it is: a connectivity
			// tester built from the adapter's package would be the whole
			// adapter under the wrong name, and without its flags.
			isAdapterName := strings.Contains(args, "lc_adapter_")
			isAdapterPkg := strings.HasSuffix(args, "./containers/general")
			if isAdapterName != isAdapterPkg {
				t.Errorf("%s: step %q builds %s under a name of the other program", file, s.ID, s.Args[len(s.Args)-1])
			}
		}
		if builds < 20 {
			t.Errorf("%s: found %d go build steps, expected the adapter and connectivity builds", file, builds)
		}
	}

	for file, want := range map[string][]string{
		"../containers/general/Dockerfile": {"-trimpath", "-tags disable_grpc_modules", `-ldflags "-s -w `},
		"build_windows_legacy.sh":          {"-trimpath", "-tags disable_grpc_modules", "ldflags='-s -w'"},
	} {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("reading %s: %v", file, err)
		}
		for _, flag := range want {
			if !strings.Contains(string(data), flag) {
				t.Errorf("%s builds without %s", file, flag)
			}
		}
	}
}
