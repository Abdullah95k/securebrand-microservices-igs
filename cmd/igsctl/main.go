// Command igsctl is igs's operations CLI (fbctl's counterpart on schema ig
// and the ig topics).
//
//	igsctl migrate up|down|status        schema ig's migrations, registry seed and partitions
//	igsctl kafka apply [--apply]          compare configs/ig/topics.yaml with the cluster; --apply creates missing topics
//	igsctl schemas apply|check            register the ig.v1 schemas (BACKWARD_TRANSITIVE) / dry run; content.* left out
//	igsctl apikey create --name N --scopes jobs:write,profiles:write,data:read
//	igsctl apikey revoke --prefix P
//	igsctl registry list
//	igsctl registry set --file query.json
//	igsctl registry import --file phase0/out/registry.yaml   make every query of a registry file active
//	igsctl dlq replay [--reason R] [--max N] [--persist]
//	igsctl discovery evidence              names waiting and what their checks found, by kind of evidence (counts; reads only)
//	igsctl discovery keywords seed|import --file F|list|enable ID|disable ID   the shared Iraq place list
//	igsctl raw shapes [--query post_page] [--since 24h]   the structure of responses igs could not read; prints no content
//	igsctl raw lists [--since 72h] [--compare 40]         the structure of the answers about accounts whose list of posts is empty, beside accounts with posts; prints no content
//	igsctl repair times [--apply]         comments stored under another time than their post's: counts them; --apply moves and joins them
//	igsctl pages count                     list first: how many posts wait for their page, were read, are gone (numbers only; reads only)
//	igsctl shared status                   the shared addresses: what each did today and their stops, by number (reads only)
//	igsctl shared on [--address N]         end a shared address's stops, or the whole group's; shared off stops the group
//	igsctl pages owe --since 72h [--apply] posts of list-first accounts stored without their comments: counts them; --apply has their pages read again
//	igsctl health                          what to check first: schedule, jobs, last data, exits, lag (exit 1 when BAD)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
	plog "github.com/abdullah95k/securebrand-microservices-igs/internal/platform/log"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: igsctl [--config file] <command> [args]
commands:
  migrate up|down|status
  kafka apply [--apply] [--grow-partitions] [--set-retention] [--include-content] [--partitions-cap N] [--replicas N]
  schemas apply | schemas check [--include-content]
  apikey create --name NAME [--scopes s1,s2] [--rate N]
  apikey revoke --prefix PREFIX
  registry list | registry set --file query.json | registry import --file registry.yaml [--keep-promoted]
  dlq replay [--reason R] [--max N] [--idle 10s] [--persist]
  discovery import --file accounts.txt [--origin google|facebook|youtube|manual]
  discovery evidence
  discovery keywords seed | import --file F.yaml|F.csv | list [--language L] [--group G] | enable ID | disable ID
  profiles import --file accounts.txt [--client NAME] [--tier hot|warm|long_tail|auto | --interval 30m] [--paused] [--no-backfill]
                  [--max-age-days N] [--counts] [--list-first]
  profiles tier --file accounts.txt (--tier hot|warm|long_tail|auto | --interval 30m)
  profiles pause --file accounts.txt | profiles resume --file accounts.txt
  profiles list-first --file accounts.txt [--off]
  pages count | pages owe --since 72h [--apply]
  shared status | shared on [--address N] | shared off
  raw shapes [--query post_page] [--since 24h] [--max 200] [--compare 40]
  raw lists [--since 72h] [--compare 40]
  repair times [--apply] [--posts] [--batch 50] [--pause 200ms]
  health`)
	os.Exit(2)
}

func main() {
	global := flag.NewFlagSet("igsctl", flag.ExitOnError)
	cfgPath := global.String("config", os.Getenv("IGS_CONFIG"), "config file")
	_ = global.Parse(os.Args[1:])
	args := global.Args()
	if len(args) < 1 {
		usage()
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fail(err)
	}
	plog.Setup("igsctl", cfg.Log.Level, "text")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	cmd, rest := args[0], args[1:]
	sub := ""
	if len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
		sub, rest = rest[0], rest[1:]
	}
	switch cmd + " " + sub {
	case "migrate up", "migrate down", "migrate status":
		err = migrate(ctx, cfg, sub)
	case "kafka apply":
		err = kafkaApply(ctx, cfg, rest)
	case "schemas apply", "schemas check":
		err = schemasApply(ctx, cfg, sub == "check", rest)
	case "apikey create":
		err = apikeyCreate(ctx, cfg, rest)
	case "apikey revoke":
		err = apikeyRevoke(ctx, cfg, rest)
	case "registry list":
		err = registryList(ctx, cfg)
	case "registry set":
		err = registrySet(ctx, cfg, rest)
	case "registry import":
		err = registryImport(ctx, cfg, rest)
	case "dlq replay":
		err = dlqReplay(ctx, cfg, rest)
	case "discovery import":
		err = discoveryImport(ctx, cfg, rest)
	case "discovery evidence":
		err = discoveryEvidence(ctx, cfg, rest)
	case "discovery keywords":
		err = discoveryKeywords(ctx, cfg, rest)
	case "profiles import":
		err = profilesImport(ctx, cfg, rest)
	case "profiles list-first":
		err = profilesListFirst(ctx, cfg, rest)
	case "pages count":
		err = pagesCount(ctx, cfg, rest)
	case "pages owe":
		err = pagesOwe(ctx, cfg, rest)
	case "shared status":
		err = sharedStatus(ctx, cfg, rest)
	case "shared on", "shared off":
		err = sharedSwitch(ctx, cfg, rest, sub == "on")
	case "raw shapes":
		err = rawShapes(ctx, cfg, rest)
	case "raw lists":
		err = rawLists(ctx, cfg, rest)
	case "repair times":
		err = repairTimes(ctx, cfg, rest)
	case "health ":
		err = healthCmd(ctx, cfg)
	case "profiles tier":
		err = profilesTier(ctx, cfg, rest)
	case "profiles pause", "profiles resume":
		err = profilesEnable(ctx, cfg, rest, sub == "resume")
	default:
		usage()
	}
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "igsctl:", err)
	os.Exit(1)
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
