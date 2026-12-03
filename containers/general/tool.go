package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/refractionPOINT/go-limacharlie/limacharlie"
	"github.com/refractionPOINT/usp-adapters/1password"
	"github.com/refractionPOINT/usp-adapters/abnormal_security"
	"github.com/refractionPOINT/usp-adapters/azure_event_hub"
	usp_bigquery "github.com/refractionPOINT/usp-adapters/bigquery"
	"github.com/refractionPOINT/usp-adapters/bitwarden"
	"github.com/refractionPOINT/usp-adapters/box"
	"github.com/refractionPOINT/usp-adapters/cato"
	"github.com/refractionPOINT/usp-adapters/cylance"
	"github.com/refractionPOINT/usp-adapters/defender"
	"github.com/refractionPOINT/usp-adapters/duo"
	"github.com/refractionPOINT/usp-adapters/entraid"
	"github.com/refractionPOINT/usp-adapters/evtx"
	"github.com/refractionPOINT/usp-adapters/falconcloud"
	"github.com/refractionPOINT/usp-adapters/file"
	"github.com/refractionPOINT/usp-adapters/gcs"
	"github.com/refractionPOINT/usp-adapters/gmail"
	"github.com/refractionPOINT/usp-adapters/harmony"
	"github.com/refractionPOINT/usp-adapters/hubspot"
	"github.com/refractionPOINT/usp-adapters/imap"
	"github.com/refractionPOINT/usp-adapters/itglue"
	"github.com/refractionPOINT/usp-adapters/k8s_pods"
	"github.com/refractionPOINT/usp-adapters/mac_unified_logging"
	"github.com/refractionPOINT/usp-adapters/mimecast"
	"github.com/refractionPOINT/usp-adapters/ms_graph"
	"github.com/refractionPOINT/usp-adapters/o365"
	"github.com/refractionPOINT/usp-adapters/okta"
	"github.com/refractionPOINT/usp-adapters/pandadoc"
	"github.com/refractionPOINT/usp-adapters/prisma_saas"
	"github.com/refractionPOINT/usp-adapters/proofpoint_tap"
	"github.com/refractionPOINT/usp-adapters/pubsub"
	"github.com/refractionPOINT/usp-adapters/s3"
	"github.com/refractionPOINT/usp-adapters/sentinelone"
	"github.com/refractionPOINT/usp-adapters/servicenow"
	"github.com/refractionPOINT/usp-adapters/simulator"
	"github.com/refractionPOINT/usp-adapters/slack"
	"github.com/refractionPOINT/usp-adapters/sophos"
	"github.com/refractionPOINT/usp-adapters/sqs"
	"github.com/refractionPOINT/usp-adapters/sqs-files"
	"github.com/refractionPOINT/usp-adapters/stdin"
	"github.com/refractionPOINT/usp-adapters/sublime"
	"github.com/refractionPOINT/usp-adapters/syslog"
	"github.com/refractionPOINT/usp-adapters/threatlocker"
	"github.com/refractionPOINT/usp-adapters/trendmicro"
	"github.com/refractionPOINT/usp-adapters/wel"
	"github.com/refractionPOINT/usp-adapters/wiz"
	"github.com/refractionPOINT/usp-adapters/zendesk"

	"github.com/refractionPOINT/usp-adapters/utils"

	"github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/usp-adapters/containers/conf"
	confupdateclient "github.com/refractionPOINT/usp-adapters/containers/general/conf_update_client"
	"gopkg.in/yaml.v3"
)

type USPClient interface {
	Close() error
}

type AdapterStats struct {
	m                sync.Mutex
	lastAck          time.Time
	lastBackPressure time.Time
}

type Configuration struct {
	conf.GeneralConfigs `json:",inline" yaml:",inline"`

	SensorType string `json:"sensor_type" yaml:"sensor_type"`

	// If a literal config is not specified, the OID and GUID
	// will be used to fetch the config from Limacharlie
	// and update the config in real time.
	Cloud struct {
		OID        string `json:"oid" yaml:"oid"`
		ConfGUID   string `json:"conf_guid" yaml:"conf_guid"`
		ShowConfig bool   `json:"show_config" yaml:"show_config"`
	} `json:"cloud" yaml:"cloud"`
}

func logError(format string, elems ...interface{}) string {
	s := fmt.Sprintf(format+"\n", elems...)
	os.Stderr.Write([]byte(s))
	return s
}

func log(format string, elems ...interface{}) {
	fmt.Printf(format+"\n", elems...)
}

func printStruct(prefix string, s interface{}, isTop bool) {
	val := reflect.ValueOf(s)
	for i := 0; i < val.Type().NumField(); i++ {
		// logError("%#v", val.Type().Field(i))
		tag := val.Type().Field(i).Tag.Get("json")
		if tag == "-" {
			continue
		}
		components := strings.Split(tag, ",")
		p := components[0]
		if val.Type() == reflect.TypeFor[uspclient.ClientOptions]() &&
			(p == "liveness_timeout" || p == "reconnect_timeout") {
			continue
		}
		if prefix != "" {
			p = fmt.Sprintf("%s.%s", prefix, p)
		}
		if isTop {
			logError("\nFor %s\n----------------------------------", p)
			p = ""
		}
		e := val.Field(i)
		if e.Kind() == reflect.Struct {
			printStruct(p, e.Interface(), false)
		} else {
			logError(p)
		}
	}
}

func printUsage() {
	logError("Usage: ./adapter adapter_type [config_file.yaml | <param>...]")
	logError("Available configs:\n")
	printStruct("", Configuration{}, true)
}

func printConfig(method string, c interface{}) {
	b, _ := yaml.Marshal(c)
	log("Configs in use (%s):\n----------------------------------\n%s----------------------------------\n", method, string(b))
}

func main() {
	log("starting")

	// Installing or removing the service is not running the adapter.
	if len(os.Args) < 2 || !(strings.HasPrefix(os.Args[1], "-install") || strings.HasPrefix(os.Args[1], "-remove")) {
		initCrashReporting(os.Args[1:])
	}

	if len(os.Args) > 1 && strings.HasPrefix(os.Args[1], "-") {
		if err := serviceMode(os.Args[0], os.Args[1], os.Args[2:]); err != nil {
			logError("service: %v", err)
			os.Exit(1)
		}
		return
	}

	method, configsToRun, err := parseConfigs(os.Args[1:])
	if err != nil {
		printUsage()
		logError("\nerror: %s", err)
		os.Exit(1)
	}
	if len(configsToRun) == 0 {
		logError("no configs to run")
		os.Exit(1)
		return
	}
	mCurrentlyRunning := sync.Mutex{}
	clients := []USPClient{}
	chRunnings := make(chan struct{})
	healthCheckPortRequested := 0
	for _, config := range configsToRun {
		// If an OID and GUID are specified, we will start a conf update client
		// to update the config in real time.
		showConfig := true
		var confUpdateClient *confupdateclient.ConfUpdateClient
		if config.Cloud.ConfGUID != "" && config.Cloud.OID != "" {
			var confData map[string]interface{}
			confUpdateClient, confData, err = confupdateclient.NewConfUpdateClient(config.Cloud.OID, config.Cloud.ConfGUID, &limacharlie.LCLoggerZerolog{})
			if err != nil {
				logError("error creating conf update client: %v", err)
				exitProcess(1)
			}
			// Use this new config to run the adapter.
			if err := limacharlie.Dict(confData).UnMarshalToStruct(config); err != nil {
				logError("error unmarshalling conf update: %v", err)
				exitProcess(1)
			}
			method = config.SensorType
			showConfig = config.Cloud.ShowConfig
		}

		log("starting adapter: %s", method)
		client, chRunning, err := runAdapter(context.Background(), method, *config, showConfig)
		if err != nil {
			logError("error running adapter: %v", err)
			exitProcess(1)
		}
		mCurrentlyRunning.Lock()
		clients = append(clients, client)
		mCurrentlyRunning.Unlock()
		go func() {
			<-chRunning
			// Check if the client is still in the list.
			// If it is not, it means that we are stopping
			// the client in a controlled way and want to
			// keep going.
			isFound := false
			mCurrentlyRunning.Lock()
			for _, c := range clients {
				if c == client {
					isFound = true
				}
			}
			mCurrentlyRunning.Unlock()
			if !isFound {
				return
			}
			chRunnings <- struct{}{}
		}()
		if config.Healthcheck != 0 {
			healthCheckPortRequested = config.Healthcheck
		}
		if confUpdateClient != nil {
			log("watching for conf updates")
			go func() {
				defer confUpdateClient.Close()

				newConfig := Configuration{}
				if err := confUpdateClient.WatchForChanges(1*time.Minute, func(data map[string]interface{}) {
					if err := limacharlie.Dict(data).UnMarshalToStruct(&newConfig); err != nil {
						logError("error unmarshalling conf update: %v", err)
					}
					log("stopping previous adapter")
					// Remove the previous client from the list.
					mCurrentlyRunning.Lock()
					for i, c := range clients {
						if c == client {
							clients = append(clients[:i], clients[i+1:]...)
						}
					}
					mCurrentlyRunning.Unlock()

					if err := client.Close(); err != nil {
						logError("error closing client: %v", err)
					}

					// Wait for the client to be closed.
					<-chRunning

					log("starting new adapter")
					client, chRunning, err = runAdapter(context.Background(), method, newConfig, showConfig)
				}); err != nil {
					logError("error watching for conf updates: %v", err)
				}
			}()
		}
	}

	// If healthchecks were requested, start it.
	if healthCheckPortRequested != 0 {
		if err := startHealthChecks(healthCheckPortRequested); err != nil {
			logError("error starting healthchecks: %v", err)
			exitProcess(1)
		}
	}

	osSignals := make(chan os.Signal, 1)
	signal.Notify(osSignals, os.Interrupt, syscall.SIGTERM)

	select {
	case <-osSignals:
		log("received signal to exit")
		break
	case <-chRunnings:
		log("client stopped")
		break
	}
	for _, client := range clients {
		if err := client.Close(); err != nil {
			logError("error closing client: %v", err)
			exitProcess(1)
		}
	}
	// Report repeats still folded in the limiters before exiting.
	flushLogLimiters(true)
	log("exited")
}

func runAdapter(ctx context.Context, method string, configs Configuration, showConfig bool) (USPClient, chan struct{}, error) {
	var client USPClient
	var chRunning chan struct{}
	var err error

	var configToShow interface{}

	if method == "syslog" {
		configs.Syslog.ClientOptions = applyLogging(configs.Syslog.ClientOptions)
		configs.Syslog.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Syslog
		client, chRunning, err = usp_syslog.NewSyslogAdapter(ctx, configs.Syslog)
	} else if method == "pubsub" {
		configs.PubSub.ClientOptions = applyLogging(configs.PubSub.ClientOptions)
		configs.PubSub.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.PubSub
		client, chRunning, err = usp_pubsub.NewPubSubAdapter(ctx, configs.PubSub)
	} else if method == "gcs" {
		configs.Gcs.ClientOptions = applyLogging(configs.Gcs.ClientOptions)
		configs.Gcs.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Gcs
		client, chRunning, err = usp_gcs.NewGCSAdapter(ctx, configs.Gcs)
	} else if method == "s3" {
		configs.S3.ClientOptions = applyLogging(configs.S3.ClientOptions)
		configs.S3.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.S3
		client, chRunning, err = usp_s3.NewS3Adapter(ctx, configs.S3)
	} else if method == "stdin" {
		configs.Stdin.ClientOptions = applyLogging(configs.Stdin.ClientOptions)
		configs.Stdin.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Stdin
		client, chRunning, err = usp_stdin.NewStdinAdapter(ctx, configs.Stdin)
	} else if method == "1password" {
		configs.OnePassword.ClientOptions = applyLogging(configs.OnePassword.ClientOptions)
		configs.OnePassword.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.OnePassword
		client, chRunning, err = usp_1password.NewOnePasswordpAdapter(ctx, configs.OnePassword)
	} else if method == "abnormal_security" {
		configs.AbnormalSecurity.ClientOptions = applyLogging(configs.AbnormalSecurity.ClientOptions)
		configs.AbnormalSecurity.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.AbnormalSecurity
		client, chRunning, err = usp_abnormal_security.NewAbnormalSecurityAdapter(ctx, configs.AbnormalSecurity)
	} else if method == "bitwarden" {
		configs.Bitwarden.ClientOptions = applyLogging(configs.Bitwarden.ClientOptions)
		configs.Bitwarden.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Bitwarden
		client, chRunning, err = usp_bitwarden.NewBitwardenAdapter(ctx, configs.Bitwarden)
	} else if method == "itglue" {
		configs.ITGlue.ClientOptions = applyLogging(configs.ITGlue.ClientOptions)
		configs.ITGlue.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.ITGlue
		client, chRunning, err = usp_itglue.NewITGlueAdapter(ctx, configs.ITGlue)
	} else if method == "sophos" {
		configs.Sophos.ClientOptions = applyLogging(configs.Sophos.ClientOptions)
		configs.Sophos.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Sophos
		client, chRunning, err = usp_sophos.NewSophosAdapter(ctx, configs.Sophos)
	} else if method == "okta" {
		configs.Okta.ClientOptions = applyLogging(configs.Okta.ClientOptions)
		configs.Okta.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Okta
		client, chRunning, err = usp_okta.NewOktaAdapter(ctx, configs.Okta)
	} else if method == "office365" {
		configs.Office365.ClientOptions = applyLogging(configs.Office365.ClientOptions)
		configs.Office365.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Office365
		client, chRunning, err = usp_o365.NewOffice365Adapter(ctx, configs.Office365)
	} else if method == "wiz" {
		configs.Wiz.ClientOptions = applyLogging(configs.Wiz.ClientOptions)
		configs.Wiz.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Wiz
		client, chRunning, err = usp_wiz.NewWizAdapter(ctx, configs.Wiz)
	} else if method == "wel" {
		configs.Wel.ClientOptions = applyLogging(configs.Wel.ClientOptions)
		configs.Wel.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Wel
		client, chRunning, err = usp_wel.NewWELAdapter(ctx, configs.Wel)
	} else if method == "mac_unified_logging" {
		configs.MacUnifiedLogging.ClientOptions = applyLogging(configs.MacUnifiedLogging.ClientOptions)
		configs.MacUnifiedLogging.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.MacUnifiedLogging
		client, chRunning, err = usp_mac_unified_logging.NewMacUnifiedLoggingAdapter(ctx, configs.MacUnifiedLogging)
	} else if method == "azure_event_hub" {
		configs.AzureEventHub.ClientOptions = applyLogging(configs.AzureEventHub.ClientOptions)
		configs.AzureEventHub.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.AzureEventHub
		client, chRunning, err = usp_azure_event_hub.NewEventHubAdapter(ctx, configs.AzureEventHub)
	} else if method == "duo" {
		configs.Duo.ClientOptions = applyLogging(configs.Duo.ClientOptions)
		configs.Duo.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Duo
		client, chRunning, err = usp_duo.NewDuoAdapter(ctx, configs.Duo)
	} else if method == "cato" {
		configs.Cato.ClientOptions = applyLogging(configs.Cato.ClientOptions)
		configs.Cato.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Cato
		client, chRunning, err = usp_cato.NewCatoAdapter(ctx, configs.Cato)
	} else if method == "cylance" {
		configs.Cylance.ClientOptions = applyLogging(configs.Cylance.ClientOptions)
		configs.Cylance.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Cylance
		client, chRunning, err = usp_cylance.NewCylanceAdapter(ctx, configs.Cylance)
	} else if method == "entraid" {
		configs.EntraID.ClientOptions = applyLogging(configs.EntraID.ClientOptions)
		configs.EntraID.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.EntraID
		client, chRunning, err = usp_entraid.NewEntraIDAdapter(ctx, configs.EntraID)
	} else if method == "defender" {
		configs.Defender.ClientOptions = applyLogging(configs.Defender.ClientOptions)
		configs.Defender.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Defender
		client, chRunning, err = usp_defender.NewDefenderAdapter(ctx, configs.Defender)
	} else if method == "slack" {
		configs.Slack.ClientOptions = applyLogging(configs.Slack.ClientOptions)
		configs.Slack.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Slack
		client, chRunning, err = usp_slack.NewSlackAdapter(ctx, configs.Slack)
	} else if method == "sqs" {
		configs.Sqs.ClientOptions = applyLogging(configs.Sqs.ClientOptions)
		configs.Sqs.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Sqs
		client, chRunning, err = usp_sqs.NewSQSAdapter(ctx, configs.Sqs)
	} else if method == "sqs-files" {
		configs.SqsFiles.ClientOptions = applyLogging(configs.SqsFiles.ClientOptions)
		configs.SqsFiles.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.SqsFiles
		client, chRunning, err = usp_sqs_files.NewSQSFilesAdapter(ctx, configs.SqsFiles)
	} else if method == "simulator" {
		configs.Simulator.ClientOptions = applyLogging(configs.Simulator.ClientOptions)
		configs.Simulator.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Simulator
		client, chRunning, err = usp_simulator.NewSimulatorAdapter(ctx, configs.Simulator)
	} else if method == "file" {
		configs.File.ClientOptions = applyLogging(configs.File.ClientOptions)
		configs.File.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.File
		client, chRunning, err = usp_file.NewFileAdapter(ctx, configs.File)
	} else if method == "evtx" {
		configs.Evtx.ClientOptions = applyLogging(configs.Evtx.ClientOptions)
		configs.Evtx.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Evtx
		client, chRunning, err = usp_evtx.NewEVTXAdapter(ctx, configs.Evtx)
	} else if method == "k8s_pods" {
		configs.K8sPods.ClientOptions = applyLogging(configs.K8sPods.ClientOptions)
		configs.K8sPods.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.K8sPods
		client, chRunning, err = usp_k8s_pods.NewK8sPodsAdapter(ctx, configs.K8sPods)
	} else if method == "bigquery" {
		configs.BigQuery.ClientOptions = applyLogging(configs.BigQuery.ClientOptions)
		configs.BigQuery.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.BigQuery
		client, chRunning, err = usp_bigquery.NewBigQueryAdapter(ctx, configs.BigQuery)
	} else if method == "imap" {
		configs.Imap.ClientOptions = applyLogging(configs.Imap.ClientOptions)
		configs.Imap.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Imap
		client, chRunning, err = usp_imap.NewImapAdapter(ctx, configs.Imap)
	} else if method == "gmail" {
		configs.Gmail.ClientOptions = applyLogging(configs.Gmail.ClientOptions)
		configs.Gmail.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Gmail
		client, chRunning, err = usp_gmail.NewGmailAdapter(ctx, configs.Gmail)
	} else if method == "hubspot" {
		configs.HubSpot.ClientOptions = applyLogging(configs.HubSpot.ClientOptions)
		configs.HubSpot.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.HubSpot
		client, chRunning, err = usp_hubspot.NewHubSpotAdapter(ctx, configs.HubSpot)
	} else if method == "falconcloud" {
		configs.FalconCloud.ClientOptions = applyLogging(configs.FalconCloud.ClientOptions)
		configs.FalconCloud.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.FalconCloud
		client, chRunning, err = usp_falconcloud.NewFalconCloudAdapter(ctx, configs.FalconCloud)
	} else if method == "harmony" {
		configs.Harmony.ClientOptions = applyLogging(configs.Harmony.ClientOptions)
		configs.Harmony.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Harmony
		client, chRunning, err = usp_harmony.NewHarmonyAdapter(ctx, configs.Harmony)
	} else if method == "mimecast" {
		configs.Mimecast.ClientOptions = applyLogging(configs.Mimecast.ClientOptions)
		configs.Mimecast.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Mimecast
		client, chRunning, err = usp_mimecast.NewMimecastAdapter(ctx, configs.Mimecast)
	} else if method == "ms_graph" {
		configs.MsGraph.ClientOptions = applyLogging(configs.MsGraph.ClientOptions)
		configs.MsGraph.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.MsGraph
		client, chRunning, err = usp_ms_graph.NewMsGraphAdapter(ctx, configs.MsGraph)
	} else if method == "zendesk" {
		configs.Zendesk.ClientOptions = applyLogging(configs.Zendesk.ClientOptions)
		configs.Zendesk.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Zendesk
		client, chRunning, err = usp_zendesk.NewZendeskAdapter(ctx, configs.Zendesk)
	} else if method == "pandadoc" {
		configs.PandaDoc.ClientOptions = applyLogging(configs.PandaDoc.ClientOptions)
		configs.PandaDoc.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.PandaDoc
		client, chRunning, err = usp_pandadoc.NewPandaDocAdapter(ctx, configs.PandaDoc)
	} else if method == "proofpoint_tap" {
		configs.ProofpointTap.ClientOptions = applyLogging(configs.ProofpointTap.ClientOptions)
		configs.ProofpointTap.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.ProofpointTap
		client, chRunning, err = usp_proofpoint_tap.NewProofpointTapAdapter(ctx, configs.ProofpointTap)
	} else if method == "box" {
		configs.Box.ClientOptions = applyLogging(configs.Box.ClientOptions)
		configs.Box.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Box
		client, chRunning, err = usp_box.NewBoxAdapter(ctx, configs.Box)
	} else if method == "sublime" {
		configs.Sublime.ClientOptions = applyLogging(configs.Sublime.ClientOptions)
		configs.Sublime.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.Sublime
		client, chRunning, err = usp_sublime.NewSublimeAdapter(ctx, configs.Sublime)
	} else if method == "sentinel_one" {
		configs.SentinelOne.ClientOptions = applyLogging(configs.SentinelOne.ClientOptions)
		configs.SentinelOne.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.SentinelOne
		client, chRunning, err = usp_sentinelone.NewSentinelOneAdapter(ctx, configs.SentinelOne)
	} else if method == "trendmicro" {
		configs.TrendMicro.ClientOptions = applyLogging(configs.TrendMicro.ClientOptions)
		configs.TrendMicro.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.TrendMicro
		client, chRunning, err = usp_trendmicro.NewTrendMicroAdapter(ctx, configs.TrendMicro)
	} else if method == "servicenow" {
		configs.ServiceNow.ClientOptions = applyLogging(configs.ServiceNow.ClientOptions)
		configs.ServiceNow.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.ServiceNow
		client, chRunning, err = usp_servicenow.NewServiceNowAdapter(ctx, configs.ServiceNow)
	} else if method == "threatlocker" {
		configs.ThreatLocker.ClientOptions = applyLogging(configs.ThreatLocker.ClientOptions)
		configs.ThreatLocker.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.ThreatLocker
		client, chRunning, err = usp_threatlocker.NewThreatLockerAdapter(ctx, configs.ThreatLocker)
	} else if method == "prisma_saas" {
		configs.PrismaSaaS.ClientOptions = applyLogging(configs.PrismaSaaS.ClientOptions)
		configs.PrismaSaaS.ClientOptions.Architecture = "usp_adapter"
		configToShow = configs.PrismaSaaS
		client, chRunning, err = usp_prisma_saas.NewPrismaSaaSAdapter(ctx, configs.PrismaSaaS)
	} else {
		return nil, nil, errors.New(logError("unknown adapter_type: %s", method))
	}

	if showConfig {
		printConfig(method, configToShow)
	}

	if err != nil {
		return nil, nil, errors.New(logError("error instantiating client: %v", err))
	}

	return client, chRunning, nil
}

func parseConfigs(args []string) (string, []*Configuration, error) {
	configsToRun := []*Configuration{}
	var err error
	if len(args) < 2 {
		return "", nil, errors.New("not enough arguments")
	}

	method := args[0]
	args = args[1:]
	if len(args) == 1 {
		log("loading config from file: %s", args[0])
		if configsToRun, err = parseConfigsFromFile(args[0]); err != nil {
			return "", nil, err
		}
		log("found %d configs to run", len(configsToRun))
	} else {
		configs := &Configuration{}
		// Read the config from the CLI.
		if err = parseConfigsFromParams(method, args, configs); err != nil {
			return "", nil, err
		}
		// Read the config from the Env.
		if err = parseConfigsFromParams(method, os.Environ(), configs); err != nil {
			return "", nil, err
		}
		configsToRun = append(configsToRun, configs)
	}
	return method, configsToRun, nil
}

func parseConfigsFromFile(filePath string) ([]*Configuration, error) {
	f, err := os.Open(filePath)
	if err != nil {
		printUsage()
		return nil, errors.New(logError("os.Open(): %v", err))
	}
	b, err := io.ReadAll(f)
	if err != nil {
		printUsage()
		return nil, errors.New(logError("io.ReadAll(): %v", err))
	}
	yamlDecoder := yaml.NewDecoder(bytes.NewBuffer(b))
	jsonDecoder := json.NewDecoder(bytes.NewBuffer(b))
	var jsonErr error
	var yamlErr error

	configsToRun := []*Configuration{}
	for {
		configs := &Configuration{}

		if jsonErr = jsonDecoder.Decode(configs); jsonErr != nil {
			if jsonErr == io.EOF {
				jsonErr = nil
			}
			break
		}
		configsToRun = append(configsToRun, configs)
	}

	for {
		configs := &Configuration{}

		if yamlErr = yamlDecoder.Decode(configs); yamlErr != nil {
			if yamlErr == io.EOF {
				yamlErr = nil
			}
			break
		}

		configsToRun = append(configsToRun, configs)
	}

	if jsonErr != nil && yamlErr != nil {
		printUsage()
		return nil, errors.New(logError("decoding error: json=%v yaml=%v", jsonErr, yamlErr))
	}

	return configsToRun, nil
}

func parseConfigsFromParams(prefix string, params []string, configs *Configuration) error {
	// Read the config from the CLI.
	if err := utils.ParseCLI(prefix, params, configs); err != nil {
		printUsage()
		return errors.New(logError("ParseCLI(): %v", err))
	}

	return nil
}

func applyLogging(o uspclient.ClientOptions) uspclient.ClientOptions {
	// The SDK's opt-in transport timers are not adapter settings. All
	// launch paths apply this after decoding their configuration.
	o.LivenessTimeout = 0
	o.ReconnectTimeout = 0
	// Every client of the process shares the report of a previous crash:
	// the first one to connect delivers it.
	o.CrashReport = pendingCrashReport
	stats := &AdapterStats{
		lastAck:          time.Now(),
		lastBackPressure: time.Now(),
	}

	// Adapter and USP client messages go through the limiter so that a
	// failure retried in a loop (e.g. a TLS error) cannot flood the logs.
	limiter := newAdapterLogLimiter()
	o.DebugLog = func(msg string) {
		limiter.Log("DBG", msg)
	}
	o.OnWarning = func(msg string) {
		limiter.Log("WRN", msg)
	}
	o.OnError = func(err error) {
		limiter.Log("ERR", err.Error())
	}
	o.BufferOptions.OnBackPressure = func() {
		stats.m.Lock()
		defer stats.m.Unlock()
		stats.lastBackPressure = time.Now()
	}
	o.BufferOptions.OnAck = func() {
		stats.m.Lock()
		defer stats.m.Unlock()
		stats.lastAck = time.Now()
	}

	go func() {
		for {
			time.Sleep(10 * time.Second)
			stats.m.Lock()
			log("FLO %s: last_ack=%s last_pressure=%s", time.Now().Format(time.Stamp), stats.lastAck.Format(time.Stamp), stats.lastBackPressure.Format(time.Stamp))
			stats.m.Unlock()
		}
	}()

	return o
}
