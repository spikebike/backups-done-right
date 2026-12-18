package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/libp2p/go-libp2p"
	"p2p-backup/internal/client"
	"p2p-backup/internal/config"
	"p2p-backup/internal/crypto"
	"p2p-backup/internal/db"
	"p2p-backup/internal/p2p"
	"p2p-backup/internal/rpc"
	"p2p-backup/internal/wizard"
)

const Version = "0.0.9"

type verbosity int

func (v *verbosity) String() string {
	return fmt.Sprintf("%d", *v)
}

func (v *verbosity) Set(s string) error {
	if s == "true" || s == "" {
		*v++
	} else {
		i, err := strconv.Atoi(s)
		if err != nil {
			return err
		}
		*v = verbosity(i)
	}
	return nil
}

func (v *verbosity) IsBoolFlag() bool {
	return true
}

// verbosityDouble implements flag.Value for -vv, setting verbosity to at least 2.
type verbosityDouble struct {
	v *verbosity
}

func (d verbosityDouble) String() string {
	if d.v == nil {
		return "false"
	}
	return fmt.Sprintf("%t", *d.v >= 2)
}

func (d verbosityDouble) Set(s string) error {
	if s == "false" || s == "0" {
		return nil
	}
	if *d.v < 2 {
		*d.v = 2
	}
	return nil
}

func (d verbosityDouble) IsBoolFlag() bool {
	return true
}

// stringSliceFlag allows repeatable CLI flags like --exclude ~/models --exclude .cache.
type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	if strings.TrimSpace(val) != "" {
		*s = append(*s, val)
	}
	return nil
}

// expandHomePath expands a leading "~" or "~/" to the current user's home directory.
func expandHomePath(p string) string {
	if p == "" || p[0] != '~' {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return p
	}
	if p == "~" {
		return home
	}
	if p[1] == '/' || p[1] == os.PathSeparator {
		return filepath.Join(home, p[2:])
	}
	return p
}

// isFloatingGlob reports whether a pattern should match across any directory
// rather than being anchored to a specific backup root:
//   - recursive globs starting with "**" (e.g. "**/.cache", "**/Code Cache")
//   - basename globs without path separators (e.g. "*.tmp", "*.swp")
func isFloatingGlob(pattern string) bool {
	norm := filepath.ToSlash(pattern)
	if norm == "**" || strings.HasPrefix(norm, "**/") {
		return true
	}
	return client.HasGlobMeta(norm) && !strings.Contains(norm, "/")
}

// resolveExcludesForRoot normalizes exclude paths/patterns for absRoot:
//   - Expands leading "~" / "~/"
//   - Keeps floating globs (e.g. "**/.cache", "*.tmp") as-is
//   - Keeps absolute paths/globs cleaned as-is
//   - Resolves relative paths/globs (e.g. "models", ".cache/pip", "projects/*/tmp") relative to absRoot
func resolveExcludesForRoot(absRoot string, rawExcludes []string) []string {
	if len(rawExcludes) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(rawExcludes))
	out := make([]string, 0, len(rawExcludes))
	for _, raw := range rawExcludes {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		ex := expandHomePath(raw)
		var resolved string
		switch {
		case isFloatingGlob(ex):
			resolved = filepath.ToSlash(ex)
		case filepath.IsAbs(ex):
			resolved = filepath.Clean(ex)
		default:
			resolved = filepath.Clean(filepath.Join(absRoot, ex))
		}
		if _, dup := seen[resolved]; !dup {
			seen[resolved] = struct{}{}
			out = append(out, resolved)
		}
	}
	return out
}

// resolveGlobalExcludes normalizes top-level client.yaml excludes (paths or globs).
func resolveGlobalExcludes(rawExcludes []string) []string {
	if len(rawExcludes) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(rawExcludes))
	out := make([]string, 0, len(rawExcludes))
	for _, raw := range rawExcludes {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		ex := expandHomePath(raw)
		var resolved string
		if filepath.IsAbs(ex) {
			resolved = filepath.Clean(ex)
		} else {
			resolved = filepath.ToSlash(ex)
		}
		if _, dup := seen[resolved]; !dup {
			seen[resolved] = struct{}{}
			out = append(out, resolved)
		}
	}
	return out
}

func main() {
	// Parse command-line flags
	configPath := flag.String("config", "client.yaml", "Path to the client configuration file")
	fakeUpload := flag.Bool("fake-upload", false, "Simulate upload process without connecting to server")
	mnemonicFlag := flag.String("mnemonic", "", "Override 24-word recovery mnemonic (useful for bare-metal recover)")
	hostFlag := flag.String("host", "", "Optional host name for hierarchical group key derivation (used with -mnemonic)")
	hostKeyFlag := flag.String("host-key", "", "Override 64-char hex derived per-host key (for provisioned managed hosts)")
	serverFlag := flag.String("server", "", "Override server address (host:port or multiaddr, useful for bare-metal recover)")
	serverKeyFlag := flag.String("server-key", "", "Override expected server ECDSA P-384 public key hex")
	serverPQKeyFlag := flag.String("server-pq-key", "", "Override expected server ML-DSA-87 fingerprint hex")
	var v verbosity
	flag.Var(&v, "v", "Verbose output: print once-a-minute progress totals during backup (use -vv or -v -v for per-file logging)")
	flag.Var(verbosityDouble{&v}, "vv", "Extra verbose output: per-file and per-batch pipeline logging (same as -v -v)")
	dbPath := flag.String("db", "backup.db", "Path to the local SQLite database")
	flag.Usage = printTopUsage
	flag.Parse()

	dbFlagExplicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "db" {
			dbFlagExplicit = true
		}
	})

	verbose := v > 0
	extraVerbose := v > 1

	log.Printf("Starting P2P Backup Client v%s", Version)

	// The remaining arguments are the directories to back up or subcommands
	args := flag.Args()
	if len(args) == 0 {
		printTopUsage()
		os.Exit(1)
	}

	command := args[0]
	if command == "help" {
		if len(args) > 1 {
			if printSubcommandHelp(args[1]) {
				return
			}
			fmt.Fprintf(os.Stderr, "Unknown command: %s\n\n", args[1])
		}
		printTopUsage()
		return
	}
	if hasHelpFlag(args[1:]) && printSubcommandHelp(command) {
		return
	}

	// Only warn about missing client.yaml for commands that actually require it.
	noConfigCmd := command == "init" || command == "bench" || command == "keygen" || command == "gen-shared-key"
	cfg, err := config.LoadClientConfig(*configPath)
	if err != nil {
		if !noConfigCmd && command != "provision" {
			log.Printf("Warning: Failed to load config file %s: %v. Using defaults.", *configPath, err)
		}
		cfg = &config.ClientConfig{}
	}

	if *mnemonicFlag != "" {
		cfg.Mnemonic = *mnemonicFlag
	}
	if *hostFlag != "" {
		cfg.HostName = *hostFlag
	}
	if *hostKeyFlag != "" {
		cfg.HostKey = *hostKeyFlag
	}
	if *serverFlag != "" {
		cfg.Server.Address = *serverFlag
	}
	if *serverKeyFlag != "" {
		cfg.Server.ExpectedServerKey = *serverKeyFlag
	}
	if *serverPQKeyFlag != "" {
		cfg.Server.ExpectedServerPQKey = *serverPQKeyFlag
	}

	// Explicit -db CLI flag takes precedence over sqlite_path in client.yaml.
	actualDBPath := *dbPath
	if !dbFlagExplicit && cfg.Storage.SQLitePath != "" {
		actualDBPath = cfg.Storage.SQLitePath
	}
	isInitCmd := (command == "init")
	isProvisionCmd := (command == "provision")
	isStatusCmd := (command == "status")
	isLsCmd := (command == "ls")
	isVerifyCmd := (command == "verify")
	isRestoreCmd := (command == "restore")
	isHistoryCmd := (command == "history")
	isChurnCmd := (command == "churn")
	isBackupCmd := (command == "backup")
	isPruneCmd := (command == "prune")
	isResetCmd := (command == "reset")
	isAddPeerCmd := (command == "addpeer")
	isUpdatePeerCmd := (command == "updatepeer")
	isListPeersCmd := (command == "listpeers")
	isAddClientCmd := (command == "addclient")
	isUpdateClientCmd := (command == "updateclient")
	isUndeleteCmd := (command == "undelete")
	isPurgeClientCmd := (command == "purgeclient")
	isListClientsCmd := (command == "listclients")
	isKeygenCmd := (command == "keygen")
	isGenSharedKeyCmd := (command == "gen-shared-key")
	isIdentityCmd := (command == "identity")
	isRecoverCmd := (command == "recover")
	isBenchCmd := (command == "bench")

	if isInitCmd {
		runInit(args[1:], *configPath, actualDBPath, *mnemonicFlag, *hostFlag, *hostKeyFlag, *serverFlag, *serverPQKeyFlag, verbose)
		return
	}

	if isProvisionCmd {
		runProvision(args[1:], cfg, *mnemonicFlag, *hostFlag)
		return
	}

	if isBenchCmd {
		runBench(args[1:])
		return
	}

	if isGenSharedKeyCmd {
		sharedHex, err := crypto.GenerateSharedKeyHex()
		if err != nil {
			log.Fatalf("Failed to generate shared key: %v", err)
		}
		fmt.Println("=== NEW SHARED DEDUPLICATION KEY GENERATED ===")
		fmt.Printf("shared_key: \"%s\"\n", sharedHex)
		fmt.Println("==============================================")
		fmt.Println("Place this under 'crypto:' in client.yaml on all machines that should share deduplication.")
		fmt.Println("Each machine should keep its own unique 'mnemonic' for its identity and private metadata backups.")
		return
	}

	if isIdentityCmd {
		id, _, err := client.ResolveClientIdentity(cfg)
		if err != nil {
			log.Fatalf("Failed to derive identity: %v", err)
		}
		if cfg.HostName != "" {
			fmt.Printf("Host Name:                             %s\n", cfg.HostName)
		}
		fmt.Printf("Client Public Key (P-384, Hex):        %s\n", id.PubKeyHex)
		fmt.Printf("Client PQ Key Fingerprint (ML-DSA-87): %s\n", id.PQKeyFingerprint)
		return
	}

	if isKeygenCmd {
		m, err := crypto.GenerateMnemonic()
		if err != nil {
			log.Fatalf("Failed to generate mnemonic: %v", err)
		}
		id, err := crypto.DeriveIdentity(m, false)
		if err != nil {
			log.Fatalf("Failed to derive identity: %v", err)
		}

		fmt.Println("=== NEW CLIENT IDENTITY GENERATED ===")
		fmt.Printf("Mnemonic: %s\n\n", m)
		fmt.Printf("Public Key (P-384, Hex): %s\n", id.PubKeyHex)
		fmt.Printf("PQ Key Fingerprint (ML-DSA-87, Hex): %s\n", id.PQKeyFingerprint)
		fmt.Println("======================================")
		fmt.Println("IMPORTANT: Write down the mnemonic. It is the ONLY way to recover your client.")
		return
	}

	if !isInitCmd && !isProvisionCmd && !isBenchCmd && !isStatusCmd && !isLsCmd && !isVerifyCmd && !isRestoreCmd && !isHistoryCmd && !isChurnCmd && !isBackupCmd && !isPruneCmd && !isResetCmd && !isAddPeerCmd && !isUpdatePeerCmd && !isListPeersCmd && !isUpdateClientCmd && !isUndeleteCmd && !isPurgeClientCmd && !isListClientsCmd && !isKeygenCmd && !isGenSharedKeyCmd && !isIdentityCmd && !isAddClientCmd && !isRecoverCmd {
		log.Fatalf("Unknown command: %s. Expected init, provision, bench, keygen, gen-shared-key, identity, recover, status, backup, ls, verify, restore, history, churn, prune, reset, addpeer, updatepeer, listpeers, addclient, updateclient, undelete, purgeclient, or listclients.", command)
	}

	var backupSources []config.BackupSource
	isBackupListCmd := false
	isBackupDryRun := false
	isBackupSeal := false
	if isBackupCmd {
		backupFS := flag.NewFlagSet("backup", flag.ExitOnError)
		listFlag := backupFS.Bool("list", false, "List all previous backup snapshots recorded in local backup.db (offline)")
		dryRunFlag := backupFS.Bool("dry-run", false, "Simulate backup and offer hashes to server (read-only) without uploading data or modifying backup.db")
		sealFlag := backupFS.Bool("seal", false, "Immediately seal the server's active open shard after backup so data replicates off-site right away")
		var cliExcludes stringSliceFlag
		backupFS.Var(&cliExcludes, "exclude", "Exclude a path or glob pattern (repeatable; supports ~, root-relative paths, and globs like '**/.cache' or '*.tmp')")
		backupFS.Var(&v, "v", "Print once-a-minute progress totals (use -vv or -v -v for per-file logging)")
		backupFS.Var(verbosityDouble{&v}, "vv", "Extra verbose per-file and per-batch logging (same as -v -v)")
		backupArgs, _ := parseSubcommandFlags(backupFS, args[1:])
		verbose = v > 0
		extraVerbose = v > 1
		isBackupDryRun = *dryRunFlag
		isBackupSeal = *sealFlag

		// Pre-resolve configured backup_directories so explicit CLI dirs also inherit
		// matching client.yaml excludes unless overridden.
		var resolvedCfgSources []config.BackupSource
		for _, src := range cfg.BackupDirectories {
			absPath, err := filepath.Abs(expandHomePath(src.Path))
			if err != nil {
				log.Printf("Warning: Failed to resolve absolute path for configured dir %s: %v", src.Path, err)
				continue
			}
			absPath = filepath.Clean(absPath)
			resolvedCfgSources = append(resolvedCfgSources, config.BackupSource{
				Path:     absPath,
				Excludes: resolveExcludesForRoot(absPath, src.Excludes),
			})
		}

		if *listFlag {
			isBackupListCmd = true
		} else if len(backupArgs) >= 1 {
			// Explicit directories provided on CLI
			for _, dir := range backupArgs {
				absPath, err := filepath.Abs(expandHomePath(dir))
				if err != nil {
					log.Fatalf("Failed to resolve absolute path for %s: %v", dir, err)
				}
				absPath = filepath.Clean(absPath)

				info, err := os.Stat(absPath)
				if err != nil {
					log.Fatalf("Failed to access directory %s: %v", absPath, err)
				}
				if !info.IsDir() {
					log.Fatalf("Path %s is not a directory", absPath)
				}

				// Combine any matching client.yaml excludes + CLI --exclude flags.
				var combinedExcludes []string
				sep := string(os.PathSeparator)
				for _, cs := range resolvedCfgSources {
					if absPath == cs.Path || strings.HasPrefix(absPath, cs.Path+sep) || cs.Path == sep {
						combinedExcludes = append(combinedExcludes, cs.Excludes...)
					}
				}
				combinedExcludes = append(combinedExcludes, cliExcludes...)

				backupSources = append(backupSources, config.BackupSource{
					Path:     absPath,
					Excludes: resolveExcludesForRoot(absPath, combinedExcludes),
				})
			}
		} else {
			// Use configured directories (+ any extra CLI --exclude flags)
			if len(resolvedCfgSources) == 0 {
				log.Fatalf("Usage: client backup [--list] [--exclude path] <dir1> [dir2] ... (or configure backup_directories in %s)", *configPath)
			}
			for _, cs := range resolvedCfgSources {
				combined := append(append([]string{}, cs.Excludes...), cliExcludes...)
				backupSources = append(backupSources, config.BackupSource{
					Path:     cs.Path,
					Excludes: resolveExcludesForRoot(cs.Path, combined),
				})
			}
		}
	}

	if verbose {
		log.Printf("Verbose logging: ENABLED")
		log.Printf("Fake upload: %v", *fakeUpload)
		log.Printf("Database path: %s", actualDBPath)
		if isBackupCmd && !isBackupListCmd {
			var paths []string
			for _, s := range backupSources {
				paths = append(paths, s.Path)
			}
			log.Printf("Backup directories: %s", strings.Join(paths, ", "))
		}
	}

	// Initialize the local SQLite database
	var database *sql.DB
	if !isRecoverCmd {
		database, err = db.InitClientDB(actualDBPath)
		if err != nil {
			log.Fatalf("Failed to initialize database: %v", err)
		}
	}

	if isBackupListCmd {
		rows, err := database.Query("SELECT id, start_time, end_time, status, offered_files, uploaded_files FROM backups ORDER BY id DESC")
		if err != nil {
			log.Fatalf("Failed to query backups: %v", err)
		}
		defer rows.Close()

		fmt.Println("=== Backup History ===")
		fmt.Printf("%-5s | %-20s | %-20s | %-10s | %-10s | %-10s\n", "ID", "Start Time", "End Time", "Status", "Offered", "Uploaded")
		fmt.Println(strings.Repeat("-", 85))

		var count int
		for rows.Next() {
			var id int
			var startTime string
			var endTime sql.NullString
			var status string
			var offered int
			var uploaded int
			if err := rows.Scan(&id, &startTime, &endTime, &status, &offered, &uploaded); err != nil {
				log.Printf("Error scanning row: %v", err)
				continue
			}

			endStr := "Running/Incomplete"
			if endTime.Valid {
				endStr = endTime.String
			}

			fmt.Printf("%-5d | %-20s | %-20s | %-10s | %-10d | %-10d\n", id, startTime, endStr, status, offered, uploaded)
			count++
		}
		if count == 0 {
			fmt.Println("No backups found.")
		}
		fmt.Println("======================")

		if database != nil {
			database.Close()
		}
		return
	}


	if isResetCmd {
		log.Println("Resetting local deduplication cache and sync states...")

		_, err = database.Exec(`DELETE FROM local_blobs`)
		if err != nil {
			log.Fatalf("Failed to clear local_blobs: %v", err)
		}

		_, err = database.Exec(`UPDATE directories SET last_seen = '1970-01-01 00:00:00'`)
		if err != nil {
			log.Fatalf("Failed to reset directories last_seen: %v", err)
		}

		_, err = database.Exec(`UPDATE file_versions SET mtime = 0, mtime_ns = -1`)
		if err != nil {
			log.Fatalf("Failed to reset files mtime: %v", err)
		}

		log.Println("Reset complete. The next 'backup' command will perform a full rescan and re-offer of all active files to the server.")
		if database != nil {
			database.Close()
		}
		return
	}


	// Offline manifest inspection commands (no server connection required).
	if isLsCmd {
		lsCmd := flag.NewFlagSet("ls", flag.ExitOnError)
		backupIDPtr := lsCmd.Int64("b", 0, "List files as of a specific backup ID (0 = latest)")
		includeDeleted := lsCmd.Bool("a", false, "Include deleted files when listing latest backup")
		lsArgs, _ := parseSubcommandFlags(lsCmd, args[1:])

		pathPrefix := ""
		if len(lsArgs) > 0 {
			pathPrefix = lsArgs[0]
		}

		entries, err := client.ListBackedUpFiles(database, context.Background(), pathPrefix, *backupIDPtr, *includeDeleted)
		if err != nil {
			log.Fatalf("Failed to list backed-up files: %v", err)
		}

		if *backupIDPtr > 0 {
			fmt.Printf("=== Backed-Up Files (as of Backup #%d) ===\n", *backupIDPtr)
		} else {
			fmt.Println("=== Backed-Up Files (Latest) ===")
		}
		fmt.Printf("%-8s | %-6s | %-12s | %-19s | %-7s | %s\n", "BackupID", "Vers", "Size (bytes)", "Modified", "Status", "Path")
		fmt.Println(strings.Repeat("-", 105))
		for _, e := range entries {
			statusStr := "active"
			if e.Deleted {
				statusStr = "deleted"
			}
			modStr := time.Unix(e.Mtime, 0).Format("2006-01-02 15:04:05")
			displayPath := e.FullPath
			if e.SymlinkTarget != "" {
				displayPath = fmt.Sprintf("%s -> %s", e.FullPath, e.SymlinkTarget)
			}
			fmt.Printf("#%-7d | %-6d | %-12d | %-19s | %-7s | %s\n", e.BackupID, e.VersionCount, e.Size, modStr, statusStr, displayPath)
		}
		if len(entries) == 0 {
			fmt.Println("No matching files found in local backup database.")
		}
		fmt.Printf("Total: %d file(s)\n", len(entries))
		if database != nil {
			database.Close()
		}
		return
	}


	if isVerifyCmd {
		verifyFS := flag.NewFlagSet("verify", flag.ExitOnError)
		backupIDPtr := verifyFS.Int64("b", 0, "Backup ID to compare against (0 = latest)")
		quietPtr := verifyFS.Bool("q", false, "Summary counts only (do not list individual differing files)")
		verifyVerbosePtr := verifyFS.Bool("v", verbose, "List all differing files including extra local files")
		vArgs, _ := parseSubcommandFlags(verifyFS, args[1:])
		verifyVerbose := *verifyVerbosePtr

		backupID := *backupIDPtr
		bFlagSet := false
		verifyFS.Visit(func(f *flag.Flag) {
			if f.Name == "b" {
				bFlagSet = true
			}
		})

		// Also accept positional backup ID: `client verify <backup_id> <dir>`
		// or `client verify <backup_id> <backed_up_dir> <local_dir>`.
		if !bFlagSet && len(vArgs) >= 2 {
			if parsedID, err := strconv.ParseInt(vArgs[0], 10, 64); err == nil && parsedID > 0 {
				backupID = parsedID
				vArgs = vArgs[1:]
			}
		}

		if len(vArgs) < 1 || len(vArgs) > 2 {
			log.Fatalf("Usage: client verify [-b backup_id] [-q] [backed_up_dir] <dir>  (or: client verify <backup_id> <dir>)")
		}

		var backupRoot, localDir string
		if len(vArgs) == 1 {
			localDir = vArgs[0]
		} else {
			backupRoot = vArgs[0]
			localDir = vArgs[1]
		}

		report, err := client.VerifyBackupAgainstDir(context.Background(), database, client.VerifyOptions{
			BackupID:        backupID,
			BackupRoot:      backupRoot,
			LocalDir:        localDir,
			ExcludeSQLiteDB: actualDBPath,
		})
		if err != nil {
			if database != nil {
				database.Close()
			}
			log.Fatalf("Verification failed: %v", err)
		}

		fmt.Printf("\n=== Backup Verification (Backup #%d) ===\n", report.BackupID)
		fmt.Printf("Backup Root:  %s\n", report.BackupRoot)
		fmt.Printf("Local Dir:    %s\n", report.LocalDir)
		fmt.Println(strings.Repeat("-", 42))
		fmt.Printf("Identical:    %d\n", report.IdenticalCount)
		fmt.Printf("Missing:      %d\n", report.MissingCount)
		fmt.Printf("Changed:      %d\n", report.ChangedCount)
		fmt.Printf("Extra:        %d\n", report.ExtraCount)
		fmt.Println("==========================================")

		if !*quietPtr {
			const defaultLimit = 50
			printed := 0
			omitted := 0
			for _, d := range report.Diffs {
				if d.Kind == client.VerifyExtra && !verifyVerbose {
					continue
				}
				if !verifyVerbose && printed >= defaultLimit {
					omitted++
					continue
				}
				switch d.Kind {
				case client.VerifyMissing:
					fmt.Printf("  [MISSING] %s\n", d.RelPath)
				case client.VerifyChanged:
					fmt.Printf("  [CHANGED] %s (%s)\n", d.RelPath, d.Reason)
				case client.VerifyExtra:
					fmt.Printf("  [EXTRA]   %s\n", d.RelPath)
				}
				printed++
			}
			if omitted > 0 {
				fmt.Printf("  ... and %d more differing file(s) (re-run with -v to list all)\n", omitted)
			}
			if report.ExtraCount > 0 && !verifyVerbose {
				fmt.Printf("  (%d extra local file(s) not in backup; re-run with -v to list them)\n", report.ExtraCount)
			}
		}

		if database != nil {
			database.Close()
		}
		return
	}


	if isHistoryCmd {
		if len(args) < 2 {
			log.Fatalf("Usage: client history <file>")
		}

		restorer := client.NewRestorer(database, nil, nil, "", verbose)
		ctx := context.Background()
		for _, target := range args[1:] {
			lookupTarget := target
			if !filepath.IsAbs(lookupTarget) {
				if absTarget, err := filepath.Abs(lookupTarget); err == nil {
					lookupTarget = absTarget
				}
			}
			if err := restorer.PrintHistory(ctx, lookupTarget); err != nil {
				log.Printf("History lookup failed for %s: %v", target, err)
			}
		}

		if database != nil {
			database.Close()
		}
		return
	}

	if isChurnCmd {
		churnFS := flag.NewFlagSet("churn", flag.ExitOnError)
		daysFlag := churnFS.Int("days", 30, "Inspect backups from the last N days (0 = all recorded history)")
		topFlag := churnFS.Int("top", 15, "Number of top directories to display")
		churnArgs, _ := parseSubcommandFlags(churnFS, args[1:])

		pathPrefix := ""
		if len(churnArgs) > 0 {
			pathPrefix = expandHomePath(churnArgs[0])
		}

		byVersions, byBytes, err := client.QueryHistoricalChurn(database, context.Background(), pathPrefix, *daysFlag, *topFlag)
		if err != nil {
			if database != nil {
				database.Close()
			}
			log.Fatalf("Failed to analyze backup churn: %v", err)
		}

		windowLabel := "all recorded backups"
		if *daysFlag > 0 {
			windowLabel = fmt.Sprintf("last %d day(s)", *daysFlag)
		}
		if pathPrefix != "" {
			fmt.Printf("=== Backup Churn Report (%s, filter: %s) ===\n", windowLabel, pathPrefix)
		} else {
			fmt.Printf("=== Backup Churn Report (%s) ===\n", windowLabel)
		}

		if len(byVersions) == 0 {
			fmt.Println("No backed-up file versions matched the selected window/filter.")
		} else {
			fmt.Println("\nTop Directories by File Versions Recorded (cache/churn hotspots):")
			fmt.Printf("  %-10s | %-10s | %-11s | %s\n", "Versions", "Files", "Total Size", "Directory")
			fmt.Println("  " + strings.Repeat("-", 92))
			for _, st := range byVersions {
				fmt.Printf("  %-10d | %-10d | %-11s | %s\n", st.Versions, st.UniqueFiles, formatHumanBytes(uint64(max(0, st.TotalBytes))), st.Dir)
			}

			fmt.Println("\nTop Directories by Versioned Bytes:")
			fmt.Printf("  %-11s | %-10s | %-10s | %s\n", "Total Size", "Versions", "Files", "Directory")
			fmt.Println("  " + strings.Repeat("-", 92))
			for _, st := range byBytes {
				fmt.Printf("  %-11s | %-10d | %-10d | %s\n", formatHumanBytes(uint64(max(0, st.TotalBytes))), st.Versions, st.UniqueFiles, st.Dir)
			}

			fmt.Println("\nTip: Exclude noisy cache directories via 'excludes:' in client.yaml (supports '**' globs),")
			fmt.Println("     with '--exclude <pattern>' on backup, or by placing an empty '.nobackup' file inside a directory.")
		}

		if database != nil {
			database.Close()
		}
		return
	}

	// Do NOT defer database.Close() here, close it after pipeline finishes

	// 1. Identity Derivation (supports standalone mnemonic, managed host_key, or group mnemonic + host_name)
	id, dataKey, err := client.ResolveClientIdentity(cfg)
	if err != nil {
		log.Fatalf("Identity error: %v", err)
	}
	// masterKey protects this host's private metadata backups (client.yaml + backup.db).
	masterKey := id.MasterKey
	if verbose && cfg.Crypto.SharedKey != "" {
		log.Println("Using configured crypto.shared_key for cross-host deduplication (identities and metadata backups remain per-host).")
	}

	p2pPrivKey := id.Libp2pPrivKey

	var rpcClient client.RPCClient
	if *fakeUpload {
		rpcClient = client.NewMockRPCClient(nil)
	} else {
		serverAddr := cfg.Server.Address
		if serverAddr == "" {
			serverAddr = "127.0.0.1:8080"
		}

		if cfg.Server.ExpectedServerKey == "" {
			log.Fatal("expected_server_key is mandatory in the 'server:' section of client.yaml. Run 'server identity' on your server to get it.")
		}
		if cfg.Server.ExpectedServerPQKey == "" {
			log.Fatal("expected_server_pq_key is mandatory in the 'server:' section of client.yaml. Run 'server identity' on your server to get it.")
		}

		rm, rmErr := p2p.NewClientResourceManager(cfg.Pipeline.UploadThreads)
		if rmErr != nil {
			log.Fatalf("Failed to initialize resource manager: %v", rmErr)
		}

		// Initialize libp2p host for the client (using random ephemeral ports since it's just dialling out)
		p2pHost, err := libp2p.New(
			libp2p.Identity(p2pPrivKey),
			libp2p.NoListenAddrs, // Client doesn't need to listen for incoming connections
			p2p.TLSOnlySecurity(),
			p2p.DialRankerOption(cfg.EffectivePreferredTransport()),
			libp2p.ResourceManager(rm),
		)
		if err != nil {
			log.Fatalf("Failed to start libp2p client host: %v", err)
		}

		ctx := context.Background()
		rpcClient, err = client.NewCapnpRPCClient(ctx, p2pHost, serverAddr, cfg.Server.ExpectedServerKey, cfg.Server.ExpectedServerPQKey, id.PQTLSCert, verbose, extraVerbose)
		if err != nil {
			log.Fatalf("Failed to connect to server at %s: %v", serverAddr, err)
		}
		defer rpcClient.Close()
	}

	if isRecoverCmd {
		ctx := context.Background()
		err := runRecover(ctx, rpcClient, masterKey, args[1:], verbose)
		if err != nil {
			log.Fatalf("Recover failed: %v", err)
		}
		return
	}

	if isAddPeerCmd {
		if len(args) < 2 {
			log.Fatalf("Usage: client addpeer <address:port>")
		}

		ctx := context.Background()
		targetAddress := args[1]
		log.Printf("Adding peer at %s...", targetAddress)

		err := rpcClient.AddPeer(ctx, targetAddress)
		if err != nil {
			log.Fatalf("Failed to add peer: %v", err)
		}
		log.Println("Peer added successfully.")

		database.Close()
		return
	}

	if isUpdatePeerCmd {
		updateCmd := flag.NewFlagSet("updatepeer", flag.ExitOnError)
		maxGB := updateCmd.Uint64("max", 0, "Set maximum storage quota in GB")
		parsedArgs, _ := parseSubcommandFlags(updateCmd, args[1:])
		if len(parsedArgs) < 2 {
			log.Fatalf("Usage: client updatepeer <id> <status> [--max=GB]")
		}

		ctx := context.Background()
		peerID, err := strconv.ParseInt(parsedArgs[0], 10, 64)
		if err != nil {
			log.Fatalf("Invalid peer ID: %v", err)
		}
		targetStatus := parsedArgs[1]

		log.Printf("Updating peer %d to status '%s' (Max: %d GB)...", peerID, targetStatus, *maxGB)

		err = rpcClient.UpdatePeer(ctx, peerID, targetStatus, *maxGB)
		if err != nil {
			log.Fatalf("Failed to update peer: %v", err)
		}
		log.Println("Peer updated successfully.")

		database.Close()
		return
	}
	if isListPeersCmd {
		ctx := context.Background()
		peers, err := rpcClient.ListPeers(ctx)
		if err != nil {
			log.Fatalf("Failed to list peers: %v", err)
		}

		var active, pending []client.PeerMeta
		for _, p := range peers {
			if p.Source == "manual" || p.Status == "trusted" {
				active = append(active, p)
			} else {
				pending = append(pending, p)
			}
		}

		header := func(title string) {
			fmt.Printf("\n=== %s ===\n", title)
			fmt.Printf("%-3s | %-20s | %-10s | %-7s | %-8s | %-10s | %-11s | %-12s | %-10s | %-10s | %-7s | %-7s | %-20s | %-19s | %s\n",
				"ID", "IP Address", "Status", "Source", "RTT", "Avail", "Inbound Pcs", "Outbound Pcs", "Inbound MB", "Outbound MB", "Uptime", "Pass%", "Contact", "Last Seen", "Reason")
			fmt.Println(strings.Repeat("-", 208))
		}

		renderPeers := func(list []client.PeerMeta) {
			for _, p := range list {
				var uptimePct, passPct float64
				if p.ChallengesMade > 0 {
					uptimePct = float64(p.ConnectionsOk) / float64(p.ChallengesMade) * 100
				}
				if p.IntegrityAttempts > 0 {
					passPct = float64(p.ChallengesPassed) / float64(p.IntegrityAttempts) * 100
				}
				rttStr := "-"
				if p.RTTMs > 0 {
					rttStr = fmt.Sprintf("%.1fms", p.RTTMs)
				}
				availStr := "-"
				if p.AvailableStorageBytes < 0 {
					availStr = "FULL"
				} else if p.AvailableStorageBytes > 0 {
					availStr = formatHumanBytes(uint64(p.AvailableStorageBytes))
				}
				fmt.Printf("%-3d | %-20s | %-10s | %-7s | %-8s | %-10s | %-11d | %-12d | %10.2f | %10.2f | %5.1f%% | %5.1f%% | %-20s | %-19s | %s\n",
					p.ID, p.IPAddress, p.Status, p.Source, rttStr, availStr,
					p.CurrentShards,
					p.OutboundStorageSize/(256*1024*1024),
					float64(p.InboundBytes)/(1024*1024),
					float64(p.OutboundBytes)/(1024*1024),
					uptimePct, passPct, p.ContactInfo, p.LastSeen, p.RejectionReason)
			}
			fmt.Println("==============================")
		}

		header("Active P2P Swarm Nodes")
		renderPeers(active)

		if len(pending) > 0 {
			header("Discovered / Pending Peers (DHT)")
			renderPeers(pending)
		}

		database.Close()
		return
	}

	if isListClientsCmd {
		ctx := context.Background()
		clients, err := rpcClient.ListClients(ctx)
		if err != nil {
			log.Fatalf("Failed to list clients: %v", err)
		}

		fmt.Println("\n=== Known Backup Clients ===")
		fmt.Printf("%-3s | %-66s | %-10s | %-10s | %-10s | %s\n", "ID", "Public Key", "Status", "Used MB", "Max GB", "Last Seen")
		fmt.Println(strings.Repeat("-", 125))
		for _, c := range clients {
			fmt.Printf("%-3d | %-66s | %-10s | %-10d | %-10d | %s\n",
				c.ID, c.PublicKey, c.Status, c.CurrentStorageSize/(1024*1024),
				c.MaxStorageSize/(1024*1024*1024), c.LastSeen)
		}
		fmt.Println("============================")

		database.Close()
		return
	}

	if isUpdateClientCmd {
		updateCmd := flag.NewFlagSet("updateclient", flag.ExitOnError)
		maxGB := updateCmd.Uint64("max", 0, "Set maximum storage quota in GB (0 = unlimited)")
		parsedArgs, _ := parseSubcommandFlags(updateCmd, args[1:])
		if len(parsedArgs) < 2 {
			log.Fatalf("Usage: client updateclient <id> <status> [--max=GB]")
		}

		ctx := context.Background()
		clientID, err := strconv.ParseUint(parsedArgs[0], 10, 64)
		if err != nil {
			log.Fatalf("Invalid client ID: %v", err)
		}
		targetStatus := parsedArgs[1]

		if *maxGB == 0 {
			log.Printf("Updating client %d to status '%s' (Max: unlimited)...", clientID, targetStatus)
		} else {
			log.Printf("Updating client %d to status '%s' (Max: %d GB)...", clientID, targetStatus, *maxGB)
		}

		err = rpcClient.UpdateClient(ctx, clientID, targetStatus, *maxGB)
		if err != nil {
			log.Fatalf("Failed to update client: %v", err)
		}
		log.Println("Client updated successfully.")

		database.Close()
		return
	}

	if isUndeleteCmd {
		undelCmd := flag.NewFlagSet("undelete", flag.ExitOnError)
		sinceFlag := undelCmd.String("since", "", "Only restore deletions from the last duration (e.g. 7d, 24h, 30m; omit to restore all retained soft-deleted blobs)")
		parsedArgs, _ := parseSubcommandFlags(undelCmd, args[1:])
		if len(parsedArgs) < 1 {
			log.Fatalf("Usage: client undelete <client_id> [--since 7d]")
		}

		clientID, err := strconv.ParseUint(parsedArgs[0], 10, 64)
		if err != nil {
			log.Fatalf("Invalid client ID: %v", err)
		}

		var sinceSeconds int64
		if strings.TrimSpace(*sinceFlag) != "" {
			dur, err := parseSinceDuration(*sinceFlag)
			if err != nil {
				log.Fatalf("Invalid --since duration %q: %v (examples: 7d, 24h, 30m)", *sinceFlag, err)
			}
			sinceSeconds = int64(dur.Seconds())
		}

		ctx := context.Background()
		restored, err := rpcClient.UndeleteClient(ctx, clientID, sinceSeconds)
		if err != nil {
			log.Fatalf("Undelete failed: %v", err)
		}
		if sinceSeconds > 0 {
			log.Printf("Restored %d soft-deleted blob(s) for client %d (deleted within last %s; client status unchanged).", restored, clientID, *sinceFlag)
		} else {
			log.Printf("Restored %d soft-deleted blob(s) for client %d (client status unchanged).", restored, clientID)
		}

		database.Close()
		return
	}

	if isPurgeClientCmd {
		purgeCmd := flag.NewFlagSet("purgeclient", flag.ExitOnError)
		parsedArgs, _ := parseSubcommandFlags(purgeCmd, args[1:])
		if len(parsedArgs) < 1 {
			log.Fatalf("Usage: client purgeclient <client_id>")
		}

		clientID, err := strconv.ParseUint(parsedArgs[0], 10, 64)
		if err != nil {
			log.Fatalf("Invalid client ID: %v", err)
		}

		ctx := context.Background()
		purged, err := rpcClient.PurgeClient(ctx, clientID)
		if err != nil {
			log.Fatalf("Purge failed: %v", err)
		}
		log.Printf("Purged %d blob(s) for client %d (client status set to 'blocked'). Shared dedup blobs owned by other clients were preserved; use 'client undelete %d' before keep_deleted_minutes expires to recover.", purged, clientID, clientID)

		database.Close()
		return
	}

	if isAddClientCmd {
		addCmd := flag.NewFlagSet("addclient", flag.ExitOnError)
		maxGB := addCmd.Uint64("max", 0, "Set maximum storage quota in GB (0 = unlimited)")
		parsedArgs, _ := parseSubcommandFlags(addCmd, args[1:])
		if len(parsedArgs) < 2 {
			log.Fatalf("Usage: client addclient <public_key> <status> [--max=GB]")
		}

		ctx := context.Background()
		clientPK := parsedArgs[0]
		targetStatus := parsedArgs[1]

		if *maxGB == 0 {
			log.Printf("Adding client %s... with status '%s' (Max: unlimited)...", clientPK[:min(16, len(clientPK))], targetStatus)
		} else {
			log.Printf("Adding client %s... with status '%s' (Max: %d GB)...", clientPK[:min(16, len(clientPK))], targetStatus, *maxGB)
		}

		err = rpcClient.AddClient(ctx, clientPK, targetStatus, *maxGB)
		if err != nil {
			log.Fatalf("Failed to add client: %v", err)
		}
		log.Println("Client added successfully.")

		database.Close()
		return
	}

	if isStatusCmd {
		ctx := context.Background()
		status, err := rpcClient.GetStatus(ctx)
		if err != nil {
			log.Fatalf("Failed to get server status: %v", err)
		}

		fmt.Println("\n=== Server Status & P2P Swarm Metrics ===")
		fmt.Printf("Uptime:                        %s\n", formatHumanDuration(status.UptimeSeconds))
		if status.RequiredPeers > 0 {
			peerExtra := ""
			var notes []string
			if status.AdoptingPeers > 0 {
				notes = append(notes, fmt.Sprintf("%d adopting", status.AdoptingPeers))
			}
			if status.RejectedPeers > 0 {
				notes = append(notes, fmt.Sprintf("%d rejected", status.RejectedPeers))
			}
			if len(notes) > 0 {
				peerExtra = " (" + strings.Join(notes, ", ") + ")"
			}
			fmt.Printf("Peers:                         %d trusted / %d required for full replication%s\n",
				status.TrustedPeers, status.RequiredPeers, peerExtra)
			fmt.Printf("Peers Needed:                  %d\n", status.PeersNeeded())
		} else {
			fmt.Printf("Peers:                         standalone mode (P2P disabled)\n")
		}
		fmt.Printf("Sealed Shards:                 %d total (%d fully replicated, %d partially replicated, %d awaiting peers)\n",
			status.TotalShards, status.FullyReplicatedShards, status.PartiallyReplicatedShards, status.UnreplicatedShards)
		if status.RequiredPeers > 0 {
			needingShards := status.PartiallyReplicatedShards + status.UnreplicatedShards
			if status.StorageNeededBytes > 0 {
				fmt.Printf("Storage Needed:                %s (for %d unreplicated/partial shard(s))\n",
					formatHumanBytes(status.StorageNeededBytes), needingShards)
			} else {
				fmt.Printf("Storage Needed:                0 B (all sealed shards replicated)\n")
			}
		}
		fmt.Printf("Partial Open Shard:            %s\n", formatPartialShardStatus(status))
		fmt.Printf("Hosted Peer Shards:            %d\n", status.HostedPeerShards)
		fmt.Println("=========================================")

		database.Close()
		return
	}

	if isRestoreCmd {
		restoreCmd := flag.NewFlagSet("restore", flag.ExitOnError)
		backupIDPtr := restoreCmd.Int64("b", 0, "Specify a backup ID to restore from (defaults to newest)")
		parsedArgs, _ := parseSubcommandFlags(restoreCmd, args[1:])
		if len(parsedArgs) < 1 {
			log.Fatalf("Usage: client restore [-b backup_id] <file or dir> [destination_dir]")
		}

		target := parsedArgs[0]
		targetBackupID := *backupIDPtr

		restoreDir := "restored_files"
		if len(parsedArgs) >= 2 {
			restoreDir = parsedArgs[1]
		}
		if err := os.MkdirAll(restoreDir, 0755); err != nil {
			log.Fatalf("Failed to create restore directory: %v", err)
		}

		restorer := client.NewRestorer(database, rpcClient, dataKey, restoreDir, verbose)

		ctx := context.Background()
		absTarget, err := filepath.Abs(target)
		if err != nil {
			log.Fatalf("Failed to resolve absolute path for %s: %v", target, err)
		}

		err = restorer.Restore(ctx, absTarget, targetBackupID)
		if err != nil {
			log.Printf("Restore failed for %s: %v", target, err)
		}

		database.Close()
		return
	}

	if isPruneCmd {
		ctx := context.Background()
		runPrune(ctx, args[1:], cfg, database, rpcClient, actualDBPath, *configPath, masterKey, verbose)
		return
	}

	if isBackupCmd {
		globalExcludes := resolveGlobalExcludes(cfg.Excludes)
		excludeCaches := cfg.EffectiveExcludeCaches()

		if isBackupDryRun {
			enableCompression := true
			if cfg.Crypto.EnableCompression != nil {
				enableCompression = *cfg.Crypto.EnableCompression
			}
			report, err := client.RunBackupDryRun(context.Background(), client.DryRunOptions{
				DB:                database,
				RPCClient:         rpcClient,
				DataKey:           dataKey,
				Sources:           backupSources,
				GlobalExcludes:    globalExcludes,
				ExcludeCaches:     &excludeCaches,
				ExcludeSQLiteDB:   actualDBPath,
				ScanThreads:       cfg.Pipeline.ScanThreads,
				CryptoThreads:     cfg.Pipeline.CryptoThreads,
				OfferThreads:      cfg.Pipeline.UploadThreads,
				BatchSize:         cfg.Pipeline.BatchUploadSize,
				MaxPipelineMemMB:  cfg.Pipeline.MaxPipelineMemMB,
				BlockSizeBytes:    cfg.Crypto.BlockSizeBytes,
				EnableCompression: enableCompression,
				Verbose:           verbose,
			})
			if err != nil {
				database.Close()
				log.Fatalf("Backup dry-run failed: %v", err)
			}
			report.PrintSummary(os.Stdout)
			database.Close()
			return
		}

		// Setup upload pipeline
		// Set up channels for the pipeline
		// 1. Crawler -> CryptoPool (Files to be encrypted/hashed or marked deleted)
		jobChan := make(chan client.FileJob, 1000)

		// 2. CryptoPool -> Uploader (Encrypted files ready for upload)
		maxMemMB := cfg.Pipeline.MaxPipelineMemMB
		if maxMemMB <= 0 {
			maxMemMB = 400 // Default to 400MB
		}
		blockSize := cfg.Crypto.BlockSizeBytes
		if blockSize <= 0 {
			blockSize = 4 * 1024 * 1024 // Default 4MB
		}
		uploadQueueSize := (maxMemMB * 1024 * 1024) / blockSize
		if uploadQueueSize <= 0 {
			uploadQueueSize = 1
		}
		uploadChan := make(chan client.UploadJob, uploadQueueSize)

		// 3. DBWriter channel
		dbJobChan := make(chan db.DBJob, 1000)
		dbWriterDone := db.StartDBWriter(database, dbJobChan)

		// Create a new backup record
		resChan := make(chan db.DBResult)
		dbJobChan <- db.DBJob{
			Query:      "INSERT INTO backups (start_time, status) VALUES (CURRENT_TIMESTAMP, 'running')",
			ResultChan: resChan,
		}
		res := <-resChan
		if res.Err != nil {
			log.Fatalf("Failed to create backup record: %v", res.Err)
		}
		backupID := res.ID

		// Initialize pipeline components
		var backupPaths []string
		for _, s := range backupSources {
			backupPaths = append(backupPaths, s.Path)
		}
		scanThreads := cfg.Pipeline.ScanThreads
		if scanThreads <= 0 {
			scanThreads = 4
		}
		// Snapshot prior directory/file counts from backup.db before this backup modifies them,
		// so incremental runs can display progress percentages based on the previous backup.
		var prevCounts client.PreviousBackupCounts
		if verbose {
			prevCounts = client.QueryPreviousBackupCounts(database, backupPaths)
		}

		crawler := client.NewCrawler(database, dbJobChan, backupPaths, jobChan, scanThreads, extraVerbose)
		crawler.ExcludeCaches = excludeCaches
		crawler.AddGlobalExcludes(globalExcludes)
		crawler.ExcludeSQLiteDB(actualDBPath)
		for _, s := range backupSources {
			if len(s.Excludes) > 0 {
				crawler.SetExcludes(s.Path, s.Excludes)
			}
		}

		archiveChan := make(chan client.FileArchive, 1000)

		stats := client.NewBackupStats()

		cryptoThreads := cfg.Pipeline.CryptoThreads
		if cryptoThreads <= 0 {
			cryptoThreads = runtime.NumCPU()
		}
		enableCompression := true
		if cfg.Crypto.EnableCompression != nil {
			enableCompression = *cfg.Crypto.EnableCompression
		}

		batchSize := cfg.Pipeline.BatchUploadSize
		if batchSize <= 0 {
			batchSize = 100 // Default
		}

		uploaderThreads := cfg.Pipeline.UploadThreads
		if uploaderThreads <= 0 {
			uploaderThreads = 2
		}

		uploader := client.NewUploader(dbJobChan, uploadChan, rpcClient, uploaderThreads, batchSize, *fakeUpload, extraVerbose, backupID, stats)
		stateManager := client.NewStateManager(database, dbJobChan, archiveChan, extraVerbose)

		cryptoPool := client.NewCryptoPool(dataKey, cryptoThreads, uploadChan, archiveChan, extraVerbose, enableCompression, stats, batchSize, uploaderThreads)
		cryptoPool.SetBlockSize(blockSize)

		if extraVerbose {
			log.Println("Pipeline components initialized. Starting threads...")
		}

		var stopProgress func()
		if verbose {
			stopProgress = client.StartBackupProgressReporter(context.Background(), time.Minute, crawler, prevCounts, jobChan, stats, log.Printf)
		}

		go stateManager.Start()

		// Start the Uploader (runs in background, consumes from uploadChan)
		uploader.Start()

		// Start the CryptoPool (runs in background, consumes from jobChan, produces to uploadChan)
		cryptoPool.Start(jobChan)

		// Start the Crawler (runs in foreground, produces to jobChan)
		// This will block until the crawler finishes walking all directories
		crawler.Start(backupID)

		// Wait for CryptoPool to finish processing all jobs
		cryptoPool.Wait()

		if extraVerbose {
			log.Println("Crypto workers finished. Closing upload channel...")
		}

		// Close uploadChan to signal Uploader that no more uploads are coming
		close(uploadChan)
		close(archiveChan)

		// Wait for Uploader to finish uploading all files
		uploader.Wait()

		stateManager.Wait()

		if stopProgress != nil {
			stopProgress()
		}

		// Roll back any file_versions from this backup referencing failed chunk uploads
		// so subsequent incremental backups retry them automatically without client reset.
		rolledBack, rbErr := uploader.RollbackFailedUploads()
		if rbErr != nil {
			log.Printf("Warning: Failed to roll back incomplete file versions: %v", rbErr)
		} else if rolledBack > 0 {
			log.Printf("Warning: Rolled back %d incomplete file version(s) due to failed chunk uploads; they will be retried on the next backup.", rolledBack)
		}

		// Record final backup status and end_time, then drain DBWriter before
		// checkpointing and closing SQLite so no buffered writes are lost.
		finalStatus := "completed"
		if uploader.FailedBatches() > 0 || len(uploader.FailedHashes()) > 0 {
			finalStatus = "completed_with_errors"
		}
		finCh := make(chan db.DBResult, 1)
		dbJobChan <- db.DBJob{
			Query:      "UPDATE backups SET end_time = CURRENT_TIMESTAMP, status = ? WHERE id = ?",
			Args:       []interface{}{finalStatus, backupID},
			ResultChan: finCh,
		}
		if finRes := <-finCh; finRes.Err != nil {
			log.Printf("Warning: Failed to mark backup #%d as %s: %v", backupID, finalStatus, finRes.Err)
		}
		close(dbJobChan)
		<-dbWriterDone

		// Print performance summary
		stats.PrintSummary()

		if verbose {
			if skipped := crawler.Metrics().SkippedCacheDirs; skipped > 0 {
				fmt.Printf("Skipped %d cache-tagged directory(ies) (CACHEDIR.TAG / .nobackup).\n", skipped)
			}
			byFiles, byBytes := crawler.TopChurnDirs(10)
			client.PrintTopChurnDirs(os.Stdout, byFiles, byBytes)
			log.Println("Backup process completed successfully.")
		} else {
			fmt.Println("Backup completed.")
		}

		// Optional automatic retention prune after a clean backup (before uploading backup.db)
		if cfg.Retention.AutoPrune && !*fakeUpload && uploader.FailedBatches() == 0 {
			policy := client.RetentionPolicyFromConfig(cfg)
			if pruneRes, pErr := client.ExecutePrune(context.Background(), database, rpcClient, policy, client.PruneOptions{}); pErr != nil {
				log.Printf("Warning: Auto-prune failed: %v", pErr)
			} else if pruneRes.ExpiredVersions > 0 || pruneRes.DeletedServerBlobs > 0 {
				fmt.Printf("Auto-prune: expired %d version(s) (%d deleted file(s)), marked %d server blob(s) deleted (%d versions kept).\n",
					pruneRes.ExpiredVersions, pruneRes.ExpiredDeletedFiles, pruneRes.DeletedServerBlobs, pruneRes.KeptVersions)
			}
		}

		// Checkpoint WAL and close the database so backup.db is self-contained for metadata upload
		_, _ = database.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
		database.Close()

		if !*fakeUpload {
			// Backup both the SQLite database and the configuration file as "Special" blobs
			metadataFiles := []string{actualDBPath, *configPath}
			err = uploadMetadata(context.Background(), metadataFiles, masterKey, rpcClient, verbose)
			if err != nil {
				log.Printf("Warning: Failed to upload metadata backup: %v", err)
			}

			if isBackupSeal {
				shardID, sealErr := rpcClient.SealActiveShard(context.Background())
				if sealErr != nil {
					log.Printf("Warning: Failed to seal active shard on server: %v", sealErr)
				} else if shardID > 0 {
					fmt.Printf("Sealed active shard #%d for immediate off-site replication.\n", shardID)
				} else if verbose {
					fmt.Println("No partial open shard to seal.")
				}
			}
		}

		return // Exit early since we already closed the DB
	}

	if database != nil {
		database.Close()
	}
}

func runBench(subArgs []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	threadsFlag := fs.String("threads", strconv.Itoa(runtime.NumCPU()), "Number of parallel worker threads, or comma-separated sweep (e.g. 1,2,4,8,16)")
	durationFlag := fs.Duration("duration", 3*time.Second, "Duration per benchmark measurement")
	blockSizeKB := fs.Int("block-kb", 4096, "Block size in KiB (default 4096 = 4 MiB, matching client chunk size)")
	poolMB := fs.Int("pool-mb", 256, "Total size in MiB of pre-generated in-memory fake data blocks")
	compressFlag := fs.Bool("compress", true, "Include Zstandard compression before hashing/encryption")
	dataPattern := fs.String("data", "random", "Fake data pattern: 'random', 'compressible', or 'zero'")
	breakdownFlag := fs.Bool("breakdown", true, "Also benchmark each pipeline stage individually at the last thread count")
	posArgs, _ := parseSubcommandFlags(fs, subArgs)

	// Allow shorthand positional thread count: `client bench 8` or `client bench 1,4,8,16`.
	threadsSpec := *threadsFlag
	threadsExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "threads" {
			threadsExplicit = true
		}
	})
	if !threadsExplicit && len(posArgs) > 0 {
		threadsSpec = posArgs[0]
	}

	threadCounts, err := client.ParseThreadCounts(threadsSpec)
	if err != nil {
		log.Fatalf("Invalid -threads: %v", err)
	}
	if *durationFlag <= 0 {
		log.Fatal("-duration must be > 0")
	}
	if *blockSizeKB <= 0 {
		log.Fatal("-block-kb must be > 0")
	}

	_, err = client.RunCryptoBench(client.CryptoBenchOptions{
		ThreadCounts: threadCounts,
		Duration:     *durationFlag,
		BlockSizeKB:  *blockSizeKB,
		PoolMB:       *poolMB,
		Compress:     *compressFlag,
		DataPattern:  *dataPattern,
		Breakdown:    *breakdownFlag,
		Out:          os.Stdout,
	})
	if err != nil {
		log.Fatalf("Benchmark failed: %v", err)
	}
}

func runProvision(subArgs []string, baseCfg *config.ClientConfig, topMnemonic, topHost string) {
	fs := flag.NewFlagSet("provision", flag.ExitOnError)
	hostFlag := fs.String("host", topHost, "Host name to derive credentials for (e.g. web-01)")
	mnemFlag := fs.String("mnemonic", topMnemonic, "24-word Group/Fleet Root Mnemonic (omit to prompt interactively or generate a new group)")
	outFlag := fs.String("out", "", "Optional output path to write a ready-to-deploy 0600 client.yaml for this host")
	srvFlag := fs.String("server", baseCfg.Server.Address, "Optional server address to embed in -out config")
	srvKeyFlag := fs.String("server-key", baseCfg.Server.ExpectedServerKey, "Optional server P-384 key to embed in -out config")
	srvPQFlag := fs.String("server-pq-key", baseCfg.Server.ExpectedServerPQKey, "Optional server ML-DSA-87 key to embed in -out config")
	posArgs, _ := parseSubcommandFlags(fs, subArgs)

	hostName := strings.TrimSpace(*hostFlag)
	if hostName == "" && len(posArgs) > 0 {
		hostName = strings.TrimSpace(posArgs[0])
	}

	reader := bufio.NewReader(os.Stdin)
	prompt := func(label string) string {
		fmt.Print(label)
		line, _ := reader.ReadString('\n')
		return strings.TrimSpace(line)
	}

	if hostName == "" {
		hostName = prompt("Enter host name to provision (e.g. web-01): ")
	}
	if hostName == "" {
		log.Fatal("Host name is required (pass -host <name>).")
	}

	mnemonic := strings.TrimSpace(*mnemFlag)
	if mnemonic == "" {
		mnemonic = prompt("Enter 24-word Group/Fleet Root Mnemonic (or press Enter to generate a new group): ")
	}

	res, err := client.ProvisionHost(client.ProvisionHostOptions{
		GroupMnemonic:       mnemonic,
		HostName:            hostName,
		ServerAddress:       *srvFlag,
		ExpectedServerKey:   *srvKeyFlag,
		ExpectedServerPQKey: *srvPQFlag,
		OutConfigPath:       *outFlag,
	})
	if err != nil {
		log.Fatalf("Provision failed: %v", err)
	}

	if res.GeneratedGroupMnemonic {
		fmt.Println("\n=== NEW 24-WORD GROUP/FLEET ROOT MNEMONIC GENERATED ===")
		fmt.Printf("Group Mnemonic: %s\n", res.GroupMnemonic)
		fmt.Println("=======================================================")
		fmt.Println("IMPORTANT: Store this phrase ONLY in your admin vault — NEVER copy it onto managed hosts.")
	}

	c := res.Credentials
	fmt.Printf("\n=== Provisioned Host Credentials (%s) ===\n", c.HostID)
	fmt.Printf("  host_name:                %s\n", c.HostID)
	fmt.Printf("  host_key:                 %s\n", c.HostKeyHex)
	fmt.Printf("  crypto.shared_key:        %s\n", c.DedupKeyHex)
	fmt.Printf("  Host P-384 Public Key:    %s\n", c.Identity.PubKeyHex)
	fmt.Printf("  Host ML-DSA-87 PQ Key:    %s\n", c.Identity.PQKeyFingerprint)
	fmt.Println("==========================================")
	if res.OutConfigPath != "" {
		fmt.Printf("Ready-to-deploy config written to: %s (mode 0600)\n", res.OutConfigPath)
	}
	fmt.Println("\nTo pre-authorize this host on the server from your admin client:")
	fmt.Printf("  client addclient %s trusted [--max=GB]\n", c.Identity.PubKeyHex)
	fmt.Printf("\nTo recover %s onto any machine later using ONLY the Group Mnemonic:\n", c.HostID)
	fmt.Printf("  client init -host %s\n", c.HostID)
}

func runInit(subArgs []string, defaultConfigPath, defaultDBPath, topMnemonic, topHost, topHostKey, topServer, topServerPQKey string, verbose bool) {
	initFS := flag.NewFlagSet("init", flag.ExitOnError)
	srvFlag := initFS.String("server", topServer, "Server address (host:port, libp2p multiaddr, or bare PeerID)")
	mnemFlag := initFS.String("mnemonic", topMnemonic, "24-word Group/Fleet recovery phrase (leave empty to prompt or generate a new one)")
	hostFlag := initFS.String("host", topHost, "Host name for hierarchical per-host key derivation (defaults to machine hostname)")
	standaloneFlag := initFS.Bool("standalone", false, "Store raw 24-word mnemonic directly in client.yaml instead of deriving per-host host_key")
	hostKeyFlag := initFS.String("host-key", topHostKey, "Optional pre-provisioned 64-char hex host_key")
	sharedKeyFlag := initFS.String("shared-key", "", "Optional pre-provisioned 64-char hex group dedup key (used with -host-key)")
	pqKeyFlag := initFS.String("server-pq-key", topServerPQKey, "Optional expected server ML-DSA-87 fingerprint hex (skips prompt when matched)")
	bootFlag := initFS.String("bootstrap", "", "Comma-separated bootstrap multiaddrs (used when resolving a bare server PeerID via DHT)")
	prefixFlag := initFS.String("protocol-prefix", "", "Optional private DHT protocol prefix (used with -bootstrap)")
	cfgOutFlag := initFS.String("config", defaultConfigPath, "Output path for client.yaml")
	dbOutFlag := initFS.String("db", defaultDBPath, "Output path for recovered backup.db")
	autoYes := initFS.Bool("yes", false, "Non-interactive quick setup: skip guided wizard prompts and automatically accept/pin server keys")
	initArgs, _ := parseSubcommandFlags(initFS, subArgs)

	// Allow positional server argument: `client init <server>`
	if *srvFlag == "" && len(initArgs) > 0 {
		*srvFlag = initArgs[0]
	}

	hostExplicit := topHost != ""
	standaloneSet := false
	initFS.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "host":
			hostExplicit = true
		case "standalone":
			standaloneSet = true
		}
	})

	mnemonic := strings.TrimSpace(*mnemFlag)
	hostName := strings.TrimSpace(*hostFlag)
	hostKey := strings.TrimSpace(*hostKeyFlag)
	serverTarget := strings.TrimSpace(*srvFlag)

	initOpts := client.InitOptions{
		HostKey:           hostKey,
		SharedKey:         strings.TrimSpace(*sharedKeyFlag),
		ExpectedPQKey:     *pqKeyFlag,
		ConfigPath:        *cfgOutFlag,
		DBPath:            *dbOutFlag,
		Verbose:           verbose,
	}

	var p *wizard.Prompter
	wizardGeneratedMnemonic := false

	if *autoYes {
		if *standaloneFlag {
			hostName = ""
		} else if hostKey == "" && hostName == "" {
			defaultHost, _ := os.Hostname()
			defaultHost = strings.TrimSpace(defaultHost)
			if defaultHost == "" {
				defaultHost = "host-1"
			}
			hostName = defaultHost
		}
		if serverTarget == "" {
			log.Fatal("Server address or PeerID is required (pass -server <addr>).")
		}
		initOpts.Mnemonic = mnemonic
		initOpts.HostName = hostName
		initOpts.ServerTarget = serverTarget
	} else {
		p = wizard.NewPrompter(os.Stdin, os.Stdout)
		wOut, err := runGuidedClientWizard(p, clientWizardInput{
			Mnemonic:      mnemonic,
			HostName:      hostName,
			HostExplicit:  hostExplicit,
			Standalone:    *standaloneFlag,
			StandaloneSet: standaloneSet,
			HostKey:       hostKey,
			ServerTarget:  serverTarget,
		})
		if err != nil {
			log.Fatalf("Client setup failed: %v", err)
		}
		if wOut.ServerTarget == "" {
			log.Fatal("Server address or PeerID is required.")
		}
		wizardGeneratedMnemonic = wOut.GeneratedMnemonic
		initOpts.Mnemonic = wOut.Mnemonic
		initOpts.HostName = wOut.HostName
		initOpts.ServerTarget = wOut.ServerTarget
		initOpts.BackupDirectories = wOut.BackupDirectories
		initOpts.ExcludeCaches = wOut.ExcludeCaches
		initOpts.GlobalExcludes = wOut.GlobalExcludes
		initOpts.GlobalExcludesSet = wOut.GlobalExcludesSet
		initOpts.EnableCompression = wOut.EnableCompression
		initOpts.AutoPrune = wOut.AutoPrune
		initOpts.KeepAll = wOut.KeepAll
	}

	for _, b := range strings.Split(*bootFlag, ",") {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			initOpts.BootstrapPeers = append(initOpts.BootstrapPeers, trimmed)
		}
	}
	initOpts.DHTProtocolPrefix = *prefixFlag

	if !*autoYes {
		initOpts.ConfirmTrust = func(probe *client.ServerProbeResult) bool {
			p.Println("\n=== Server Identity Discovered ===")
			p.Printf("  Address:               %s\n", probe.DialAddress)
			p.Printf("  Server Peer ID:        %s\n", probe.PeerID.String())
			p.Printf("  Server P-384 Key:      %s\n", probe.PubKeyHex)
			p.Printf("  Server ML-DSA-87 Key:  %s\n", probe.PQKeyFingerprint)
			p.Println("==================================")
			p.Println("Tip: verify these keys by running 'server identity' on the server.")
			return p.AskYesNo(fmt.Sprintf("Trust and pin this server in %s?", *cfgOutFlag), false)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	res, err := client.InitClient(ctx, initOpts)
	if err != nil {
		log.Fatalf("Client init failed: %v", err)
	}

	if res.GeneratedMnemonic && !wizardGeneratedMnemonic {
		if res.HostName != "" {
			fmt.Println("\n=== NEW 24-WORD GROUP RECOVERY PHRASE GENERATED ===")
			fmt.Printf("Group Mnemonic: %s\n", res.Mnemonic)
			fmt.Printf("Host Name:      %s\n", res.HostName)
			fmt.Println("===================================================")
			fmt.Println("IMPORTANT: Write down BOTH the 24-word phrase AND Host Name safely!")
			fmt.Println("           They are the ONLY way to recover this host (or add more hosts to this group).")
			fmt.Println("           The 24-word phrase was NOT written to client.yaml.")
		} else {
			fmt.Println("\n=== NEW 24-WORD RECOVERY PHRASE GENERATED ===")
			fmt.Printf("Mnemonic: %s\n", res.Mnemonic)
			fmt.Println("=============================================")
			fmt.Println("IMPORTANT: Write this phrase down safely. It is the ONLY way to recover your backups.")
		}
	}

	fmt.Printf("\nConfiguration pinned and saved to: %s (mode 0600)\n", res.ConfigPath)
	if res.HostName != "" {
		fmt.Printf("  Host Name:               %s (using derived host_key; group mnemonic not stored on disk)\n", res.HostName)
	}
	fmt.Printf("  Client P-384 Public Key: %s\n", res.ClientIdentity.PubKeyHex)
	fmt.Printf("  Client ML-DSA-87 PQ Key: %s\n", res.ClientIdentity.PQKeyFingerprint)

	switch res.Status {
	case client.InitStatusRecovered:
		fmt.Printf("\nSUCCESS: Server recognized your key and automatically recovered your backup manifest to: %s\n", res.DBPath)
		fmt.Println("Next steps:")
		fmt.Printf("  1. Inspect snapshots:  client -db %s backup --list\n", res.DBPath)
		fmt.Printf("  2. Browse files:       client -db %s ls [-b <id>] [path_prefix]\n", res.DBPath)
		fmt.Printf("  3. File versions:      client -db %s history <file_path>\n", res.DBPath)
		fmt.Printf("  4. Restore files:      client -config %s -db %s restore [-b <id>] <file_or_dir> [dest]\n", res.ConfigPath, res.DBPath)
		fmt.Printf("  5. Continue backups:   client -config %s backup\n", res.ConfigPath)

	case client.InitStatusAuthorized:
		fmt.Println("\nSUCCESS: Server recognized your key! You are authorized to run backups.")
		fmt.Println("Next steps:")
		fmt.Printf("  1. Preview backup & churn: client -config %s backup --dry-run\n", res.ConfigPath)
		fmt.Printf("  2. Run first backup:       client -config %s backup --seal\n", res.ConfigPath)
		fmt.Printf("  3. Inspect churn later:    client -db %s churn\n", res.DBPath)

	case client.InitStatusPendingApproval:
		fmt.Println("\nREGISTERED AS PENDING APPROVAL:")
		fmt.Println("  The server recorded your client key in its database with status 'pending'.")
		fmt.Println("  Ask the server admin to approve this client and set a storage quota:")
		fmt.Println("    client listclients")
		fmt.Println("    client updateclient <id> trusted [--max=GB]")
		fmt.Println("  (Or if this is your own server, set admin_public_key & admin_pq_public_key in server.yaml and restart.)")
	}
}

func runRecover(ctx context.Context, rpcClient client.RPCClient, key []byte, args []string, verbose bool) error {
	recFS := flag.NewFlagSet("recover", flag.ExitOnError)
	listFlag := recFS.Bool("list", false, "List all historical recovery bundles (backup.db snapshots) available on the server, newest first")
	versionFlag := recFS.Int("version", 1, "Recover a specific bundle version from --list (1 = newest, 2 = previous, ...)")
	hashFlag := recFS.String("hash", "", "Recover a specific bundle by hash (exact or prefix from --list)")
	posArgs, _ := parseSubcommandFlags(recFS, args)

	if *listFlag {
		bundles, err := client.ListClientRecoveryBundles(ctx, rpcClient, key, verbose)
		if err != nil {
			if errors.Is(err, client.ErrClientPendingApproval) {
				return fmt.Errorf("client is not yet approved on server (status: pending)")
			}
			return err
		}
		fmt.Println("\n=== Available Recovery Bundles (newest first) ===")
		fmt.Printf("%-4s | %-19s | %-12s | %-12s | %s\n", "Ver", "DB Modified", "DB Size", "Bundle Size", "Hash")
		fmt.Println(strings.Repeat("-", 96))
		for _, b := range bundles {
			modStr := "unknown"
			if !b.DBModTime.IsZero() {
				modStr = b.DBModTime.Local().Format("2006-01-02 15:04:05")
			}
			fmt.Printf("%-4d | %-19s | %-12d | %-12d | %s\n", b.Version, modStr, b.DBSize, b.BundleSize, b.Hash)
		}
		if len(bundles) == 0 {
			fmt.Println("No recovery bundles found for this identity.")
		} else {
			fmt.Println("=================================================")
			fmt.Println("Tip: recover an older pre-incident backup.db with: client recover --version <Ver> [destination_dir]")
		}
		return nil
	}

	destDir := ""
	if len(posArgs) > 0 {
		destDir = posArgs[0]
	} else {
		home, _ := os.UserHomeDir()
		destDir = filepath.Join(home, "recovered")
	}

	if verbose {
		log.Printf("Starting recovery (version=%d, hash=%q) into %s...", *versionFlag, *hashFlag, destDir)
	}

	_, _, recovered, err := client.RecoverClientBundleVersion(ctx, rpcClient, key, destDir, *versionFlag, *hashFlag, verbose)
	if err != nil {
		if errors.Is(err, client.ErrClientPendingApproval) {
			return fmt.Errorf("client is not yet approved on server (status: pending)")
		}
		return err
	}
	if !recovered {
		return fmt.Errorf("no special recovery blobs found for this identity")
	}

	fmt.Printf("\nRecovery complete (bundle version #%d). Files extracted to: %s\n", *versionFlag, destDir)
	fmt.Println("Next steps:")
	fmt.Printf("  1. Inspect snapshots:  client -db %s/backup.db backup --list\n", destDir)
	fmt.Printf("  2. Browse files:       client -db %s/backup.db ls [-b <id>] [path_prefix]\n", destDir)
	fmt.Printf("  3. File versions:      client -db %s/backup.db history <file_path>\n", destDir)
	fmt.Printf("  4. Restore files:      client -config %s/client.yaml -db %s/backup.db restore [-b <id>] <file_or_dir> [dest]\n", destDir, destDir)
	return nil
}

func uploadMetadata(ctx context.Context, filePaths []string, key []byte, rpcClient client.RPCClient, verbose bool) error {
	if verbose {
		log.Println("Bundling and encrypting metadata...")
	}

	// 1. Create a tar.zst bundle
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	if err != nil {
		return fmt.Errorf("failed to create zstd writer: %w", err)
	}
	tw := tar.NewWriter(enc)

	bundledCount := 0
	for _, path := range filePaths {
		data, err := os.ReadFile(path)
		if err != nil {
			log.Printf("Warning: failed to read %s: %v", path, err)
			continue
		}

		info, err := os.Stat(path)
		if err != nil {
			log.Printf("Warning: failed to stat %s: %v", path, err)
			continue
		}

		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			log.Printf("Warning: failed to create tar header for %s: %v", path, err)
			continue
		}
		// ensure the name is just the basename
		hdr.Name = filepath.Base(path)

		if err := tw.WriteHeader(hdr); err != nil {
			log.Printf("Warning: failed to write tar header for %s: %v", path, err)
			continue
		}
		if _, err := tw.Write(data); err != nil {
			log.Printf("Warning: failed to write tar data for %s: %v", path, err)
			continue
		}
		bundledCount++
	}

	if err := tw.Close(); err != nil {
		return fmt.Errorf("close tar: %w", err)
	}
	if err := enc.Close(); err != nil {
		return fmt.Errorf("close zstd: %w", err)
	}

	if bundledCount == 0 {
		return nil
	}

	// 2. Encrypt the bundle
	ciphertext, err := crypto.Encrypt(key, buf.Bytes())
	if err != nil {
		return fmt.Errorf("encrypt bundle: %w", err)
	}

	// 3. Authenticate the ciphertext with a keyed BLAKE3 MAC
	mac := crypto.SignRecoveryShard(key, ciphertext)

	// 4. Prepend MAC (64 bytes)
	authenticatedCiphertext := make([]byte, crypto.RecoveryMACSize+len(ciphertext))
	copy(authenticatedCiphertext[:crypto.RecoveryMACSize], mac)
	copy(authenticatedCiphertext[crypto.RecoveryMACSize:], ciphertext)
	ciphertext = authenticatedCiphertext

	encHash := crypto.Hash(ciphertext)
	encHashHex := hex.EncodeToString(encHash)

	m := rpc.Metadata{
		Hash:      encHashHex,
		Size:      int64(len(ciphertext)),
		IsSpecial: true,
		Type:      0, // ClientBlob
	}

	// 1. Offer the bundle blob
	plan, err := rpcClient.OfferItems(ctx, []rpc.Metadata{m})
	if err != nil {
		return fmt.Errorf("prepare upload: %w", err)
	}

	// 2. If the server needs it, upload it
	if len(plan.NeededIndices) > 0 {
		hashBytes, _ := hex.DecodeString(m.Hash)
		item := rpc.StreamItem{
			Header: rpc.StreamItemHeader{
				OpCode: rpc.OpCodePush,
				Flags:  rpc.FlagTypeClientBlob,
				Size:   uint64(len(ciphertext)),
			},
			Data: bytes.NewReader(ciphertext),
		}
		copy(item.Header.Hash[:], hashBytes)

		err = rpcClient.UploadItemsStreamed(ctx, []rpc.StreamItem{item})
		if err != nil {
			return fmt.Errorf("upload metadata stream: %w", err)
		}
		if verbose {
			log.Println("Successfully uploaded bundled metadata rescue shard.")
		}
	} else if verbose {
		log.Println("Metadata bundle already up to date on server.")
	}

	return nil
}

func runPrune(ctx context.Context, subArgs []string, cfg *config.ClientConfig, database *sql.DB, rpcClient client.RPCClient, dbPath string, cfgPath string, masterKey []byte, verbose bool) {
	fs := flag.NewFlagSet("prune", flag.ExitOnError)
	dryRunFlag := fs.Bool("dry-run", false, "Preview versions and server blobs that would be pruned without modifying backup.db or deleting on server")
	keepAllFlag := fs.Bool("keep-all", false, "Keep all historical file versions (only prune orphaned server blobs)")
	keepLastFlag := fs.Int("keep-last", -1, "Keep the newest N versions of each file")
	keepDailyFlag := fs.Int("keep-daily", -1, "Keep 1 version/day for the last N days with changes")
	keepWeeklyFlag := fs.Int("keep-weekly", -1, "Keep 1 version/week for the last N ISO weeks with changes")
	keepMonthlyFlag := fs.Int("keep-monthly", -1, "Keep 1 version/month for the last N months with changes")
	keepYearlyFlag := fs.Int("keep-yearly", -1, "Keep 1 version/year for the last N years with changes")
	keepDeletedDaysFlag := fs.Int("keep-deleted-days", -1, "Days to retain deleted files before expiring them (0 = keep forever)")
	_, _ = parseSubcommandFlags(fs, subArgs)

	policy := client.RetentionPolicyFromConfig(cfg)
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "keep-all":
			policy.KeepAll = *keepAllFlag
		case "keep-last":
			if *keepLastFlag >= 0 {
				policy.KeepLast = *keepLastFlag
			}
		case "keep-daily":
			if *keepDailyFlag >= 0 {
				policy.KeepDaily = *keepDailyFlag
			}
		case "keep-weekly":
			if *keepWeeklyFlag >= 0 {
				policy.KeepWeekly = *keepWeeklyFlag
			}
		case "keep-monthly":
			if *keepMonthlyFlag >= 0 {
				policy.KeepMonthly = *keepMonthlyFlag
			}
		case "keep-yearly":
			if *keepYearlyFlag >= 0 {
				policy.KeepYearly = *keepYearlyFlag
			}
		case "keep-deleted-days":
			if *keepDeletedDaysFlag >= 0 {
				policy.KeepDeletedDays = *keepDeletedDaysFlag
			}
		}
	})

	if policy.KeepAll {
		fmt.Println("Retention policy: keep-all (orphan server blobs only)")
	} else {
		fmt.Printf("Retention policy: keep_last=%d keep_daily=%d keep_weekly=%d keep_monthly=%d keep_yearly=%d keep_deleted_days=%d\n",
			policy.KeepLast, policy.KeepDaily, policy.KeepWeekly, policy.KeepMonthly, policy.KeepYearly, policy.KeepDeletedDays)
	}

	res, err := client.ExecutePrune(ctx, database, rpcClient, policy, client.PruneOptions{
		DryRun: *dryRunFlag,
	})
	if err != nil {
		database.Close()
		log.Fatalf("Prune failed: %v", err)
	}

	if res.DryRun {
		fmt.Printf("[DRY-RUN] Evaluated %d file(s): would keep %d version(s), expire %d version(s) (%d deleted file(s)), and mark %d of %d server blob(s) deleted.\n",
			res.TotalFilesEvaluated, res.KeptVersions, res.ExpiredVersions, res.ExpiredDeletedFiles, res.OrphanBlobsToDelete, res.ServerBlobsChecked)
		database.Close()
		return
	}

	if res.ExpiredVersions == 0 && res.ExpiredDeletedFiles == 0 && res.DeletedServerBlobs == 0 {
		fmt.Printf("Nothing to prune (%d version(s) across %d file(s) kept; %d server blob(s) in sync).\n",
			res.KeptVersions, res.TotalFilesEvaluated, res.ServerBlobsChecked)
		database.Close()
		return
	}

	fmt.Printf("Prune complete: kept %d version(s), expired %d version(s) (%d deleted file(s)), and marked %d of %d server blob(s) for deletion.\n",
		res.KeptVersions, res.ExpiredVersions, res.ExpiredDeletedFiles, res.DeletedServerBlobs, res.ServerBlobsChecked)

	// Re-upload updated backup.db metadata bundle when local history changed.
	if res.ExpiredVersions > 0 || res.ExpiredDeletedFiles > 0 {
		_, _ = database.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
		database.Close()
		if len(masterKey) > 0 && dbPath != "" {
			metadataFiles := []string{dbPath}
			if cfgPath != "" {
				metadataFiles = append(metadataFiles, cfgPath)
			}
			if err := uploadMetadata(ctx, metadataFiles, masterKey, rpcClient, verbose); err != nil {
				log.Printf("Warning: Failed to upload updated metadata backup after prune: %v", err)
			}
		}
		return
	}
	database.Close()
}

// parseSubcommandFlags parses flags with fs even when flags appear after or
// interspersed with positional arguments (e.g., `updateclient 1 trusted --max=2500`).
// A literal "--" terminates flag parsing and preserves remaining arguments as positional.
func parseSubcommandFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var flagArgs, posArgs []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if len(arg) > 1 && arg[0] == '-' {
			flagArgs = append(flagArgs, arg)
			if !strings.Contains(arg, "=") {
				name := strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-")
				if f := fs.Lookup(name); f != nil {
					isBool := false
					if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
						isBool = true
					}
					if !isBool && i+1 < len(args) {
						i++
						flagArgs = append(flagArgs, args[i])
					}
				}
			}
			continue
		}
		posArgs = append(posArgs, arg)
	}
	if err := fs.Parse(flagArgs); err != nil {
		return nil, err
	}
	return append(posArgs, fs.Args()...), nil
}

func formatHumanBytes(b uint64) string {
	const (
		kb = 1024.0
		mb = 1024.0 * 1024.0
		gb = 1024.0 * 1024.0 * 1024.0
	)
	f := float64(b)
	switch {
	case f >= gb:
		return fmt.Sprintf("%.2f GiB", f/gb)
	case f >= mb:
		return fmt.Sprintf("%.2f MiB", f/mb)
	case f >= kb:
		return fmt.Sprintf("%.1f KiB", f/kb)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatHumanDuration(secs uint64) string {
	if secs < 60 {
		return fmt.Sprintf("%ds", secs)
	}
	mins := secs / 60
	remSecs := secs % 60
	if mins < 60 {
		if remSecs == 0 {
			return fmt.Sprintf("%dm", mins)
		}
		return fmt.Sprintf("%dm %ds", mins, remSecs)
	}
	hours := mins / 60
	remMins := mins % 60
	if hours < 24 {
		if remMins == 0 {
			return fmt.Sprintf("%dh", hours)
		}
		return fmt.Sprintf("%dh %dm", hours, remMins)
	}
	days := hours / 24
	remHours := hours % 24
	if remHours == 0 {
		return fmt.Sprintf("%dd", days)
	}
	return fmt.Sprintf("%dd %dh", days, remHours)
}

func formatPartialShardStatus(status rpc.StatusInfo) string {
	if status.QueuedBytes == 0 {
		return "none (0 B)"
	}

	var detailParts []string
	if status.ShardTargetBytes > status.QueuedBytes {
		remaining := status.ShardTargetBytes - status.QueuedBytes
		detailParts = append(detailParts, fmt.Sprintf("waiting for %s more", formatHumanBytes(remaining)))
	}

	switch status.AutoSealReason {
	case rpc.AutoSealReasonIdle:
		if status.AutoSealRemainingSeconds == 0 {
			detailParts = append(detailParts, "auto-seal imminent (idle)")
		} else {
			detailParts = append(detailParts, fmt.Sprintf("or auto-seal in %s (idle)", formatHumanDuration(status.AutoSealRemainingSeconds)))
		}
	case rpc.AutoSealReasonMaxAge:
		if status.AutoSealRemainingSeconds == 0 {
			detailParts = append(detailParts, "auto-seal imminent (max age)")
		} else {
			detailParts = append(detailParts, fmt.Sprintf("or auto-seal in %s (max age)", formatHumanDuration(status.AutoSealRemainingSeconds)))
		}
	default:
		if status.RequiredPeers > 0 {
			detailParts = append(detailParts, "auto-seal disabled")
		}
	}

	prefix := formatHumanBytes(status.QueuedBytes)
	if status.ShardTargetBytes > 0 {
		prefix = fmt.Sprintf("%s / %s", formatHumanBytes(status.QueuedBytes), formatHumanBytes(status.ShardTargetBytes))
	}
	if len(detailParts) == 0 {
		return prefix
	}
	return fmt.Sprintf("%s (%s; use 'client backup --seal' to seal now)", prefix, strings.Join(detailParts, ", "))
}

func printTopUsage() {
	fmt.Println("Usage: client [global options] <command> [args...]")
	fmt.Println("\nClient Commands (any authorized host):")
	fmt.Println("  init [options]                  Guided first-time setup or bare-metal recovery (pass -yes for non-interactive)")
	fmt.Println("  backup [--list] [--dry-run] [--seal] [dir...]  Back up specified/configured directories (--seal triggers immediate off-site replication)")
	fmt.Println("  ls [-b backup_id] [-a] [path]   List backed-up files in local backup.db (offline)")
	fmt.Println("  verify [-b id] [-v] [-q] [backed_up_dir] <dir>  Compare a backup snapshot against a directory via BLAKE3 (offline)")
	fmt.Println("  restore [-b backup_id] <file|dir> [dest]  Restore files from server (default: newest backup, to 'restored_files')")
	fmt.Println("  history <file>                  List all backed-up versions of a file (offline)")
	fmt.Println("  churn [--days 30] [--top 15] [path]  Find highest-churn directories in backup.db (offline)")
	fmt.Println("  recover [destination]           Recover this host's backup.db and client.yaml from server")
	fmt.Println("  prune [flags]                   Apply GFS version retention and mark unreferenced server blobs deleted")
	fmt.Println("  reset                           Clear local dedup cache and mtimes to force a full re-scan")
	fmt.Println("  identity                        Show this host's P-384 and ML-DSA-87 public keys")
	fmt.Println("  bench [options]                 Benchmark in-memory hashing, compression, and encryption throughput (zero I/O)")
	fmt.Println("  help [command]                  Show top-level or command-specific help")
	fmt.Println("\nHost Group / Key Management Commands (offline):")
	fmt.Println("  provision -host <name> [options]  Derive per-host credentials (host_key + group dedup key) from a Group Mnemonic")
	fmt.Println("  keygen                          Generate a new 24-word BIP-39 recovery mnemonic and public key")
	fmt.Println("  gen-shared-key                  Generate a random 256-bit hex key for crypto.shared_key")
	fmt.Println("\nServer Admin Commands (requires admin_public_key in server.yaml):")
	fmt.Println("  status                          Show server status, shard replication, and queue metrics")
	fmt.Println("  listclients                     Show all known backup clients, status, and storage usage")
	fmt.Println("  addclient <key> <status> [--max=GB]     Manually authorize a client by P-384 Public Key")
	fmt.Println("  updateclient <id> <status> [--max=GB]   Update a client's status ('trusted', 'blocked') and quota")
	fmt.Println("  undelete <id> [--since 7d]              Restore soft-deleted blobs for a client before GC expiration")
	fmt.Println("  purgeclient <id>                        Block a decommissioned client and soft-delete all of its blobs")
	fmt.Println("  listpeers                       Show all actively tracked P2P swarm peers and their metrics")
	fmt.Println("  addpeer <multiaddr|addr:port>   Discover and add a remote P2P storage peer")
	fmt.Println("  updatepeer <id> <status> [--max=GB]     Update a peer's status ('trusted', 'blocked') and quota")
	fmt.Println("\nGlobal Options (pass before <command>):")
	flag.PrintDefaults()
	fmt.Println("\nRun 'client <command> --help' for command-specific options.")
}

func hasHelpFlag(subArgs []string) bool {
	for _, a := range subArgs {
		if a == "--" {
			return false
		}
		if a == "-h" || a == "-help" || a == "--help" {
			return true
		}
	}
	return false
}

// printSubcommandHelp prints usage for subcommands that don't have a standalone
// FlagSet or would otherwise require config/server connection before parsing flags.
// Returns true if help was printed; returns false for init/provision/bench so their
// own FlagSet prints the full auto-generated flag list.
func printSubcommandHelp(cmd string) bool {
	switch cmd {
	case "backup":
		fmt.Println("Usage: client [global options] backup [-v|-vv] [--exclude path] [--list] [--dry-run] [--seal] [dir1 dir2 ...]")
		fmt.Println("\nBack up specified directories (or backup_directories from client.yaml) to the server.")
		fmt.Println("At the end of every backup, uploads an encrypted recovery copy of backup.db and client.yaml.")
		fmt.Println("\nOptions:")
		fmt.Println("  -v                Print once-a-minute progress totals (adds dir/file percentages on incremental runs)")
		fmt.Println("  -vv               Extra verbose per-file and per-batch logging (same as -v -v)")
		fmt.Println("  --exclude string  Exclude a path or glob pattern (repeatable; supports ~, root-relative paths, and globs like '**/.cache' or '*.tmp')")
		fmt.Println("  --list            List all previous backup snapshots recorded in local backup.db (offline)")
		fmt.Println("  --dry-run         Scan, encrypt, and probe server (read-only) to report unchanged, new, changed, deleted,")
		fmt.Println("                    deduplicated, and to-be-uploaded files/bytes without uploading or modifying backup.db")
		fmt.Println("  --seal            Immediately seal the server's active open shard after backup so partial shards are")
		fmt.Println("                    erasure-coded and sent off-site right away instead of waiting for auto-seal")
		fmt.Println("\nExamples:")
		fmt.Println("  client backup /path/to/folder")
		fmt.Println("  client backup ~ --exclude ~/models --exclude .cache")
		fmt.Println("  client backup --seal /path/to/folder")
		fmt.Println("  client backup --dry-run /path/to/folder")
		fmt.Println("  client backup                  # back up backup_directories from client.yaml")
		fmt.Println("  client backup --list           # list backup history (offline)")
		return true
	case "ls":
		fmt.Println("Usage: client [global options] ls [-b backup_id] [-a] [path_prefix]")
		fmt.Println("\nList backed-up files recorded in local backup.db (offline).")
		fmt.Println("\nOptions:")
		fmt.Println("  -b int    List files as of a specific backup ID (0 = latest)")
		fmt.Println("  -a        Include deleted files when listing latest backup")
		return true
	case "verify":
		fmt.Println("Usage: client [global options] verify [-b backup_id] [-v] [-q] [backed_up_dir] <local_dir>")
		fmt.Println("       client [global options] verify <backup_id> <local_dir> [-v] [-q]")
		fmt.Println("\nCompare a backup snapshot in local backup.db against a directory on disk using BLAKE3 checksums (offline).")
		fmt.Println("\nOptions:")
		fmt.Println("  -b int    Backup ID to compare against (0 = latest)")
		fmt.Println("  -v        List all differing files including extra local files")
		fmt.Println("  -q        Summary counts only")
		return true
	case "restore":
		fmt.Println("Usage: client [global options] restore [-b backup_id] <file_or_dir> [destination_dir]")
		fmt.Println("\nDownload, decrypt, and restore a file or directory from the server.")
		fmt.Println("\nOptions:")
		fmt.Println("  -b int    Backup ID to restore from (0 = newest)")
		return true
	case "history":
		fmt.Println("Usage: client [global options] history <file> [file2 ...]")
		fmt.Println("\nList all backed-up versions of a file recorded in local backup.db (offline).")
		return true
	case "churn":
		fmt.Println("Usage: client [global options] churn [--days 30] [--top 15] [path_prefix]")
		fmt.Println("\nAnalyze local backup.db (offline) to identify directories generating the most file versions")
		fmt.Println("and versioned bytes — useful for spotting browser/app cache directories to exclude.")
		fmt.Println("\nOptions:")
		fmt.Println("  --days int   Inspect backups started within the last N days (default 30; 0 = all history)")
		fmt.Println("  --top int    Number of top directories to display in each table (default 15)")
		fmt.Println("\nExamples:")
		fmt.Println("  client churn")
		fmt.Println("  client churn --days 7 --top 20")
		fmt.Println("  client churn ~/snap")
		return true
	case "recover":
		fmt.Println("Usage: client [global options] recover [--list] [--version N] [--hash prefix] [destination_dir]")
		fmt.Println("\nDownload and decrypt this host's special recovery bundle (backup.db + client.yaml) into destination_dir (default ~/recovered).")
		fmt.Println("\nOptions:")
		fmt.Println("  --list         List all historical recovery bundles (newest first) with backup.db timestamps and sizes")
		fmt.Println("  --version int  Recover a specific version from --list (default 1 = newest; use 2+ to roll back a corrupted/ransomed backup.db)")
		fmt.Println("  --hash string  Recover a specific bundle by hash (exact or prefix from --list)")
		return true
	case "status":
		fmt.Println("Usage: client [global options] status")
		fmt.Println("\nDisplay server runtime, shard replication, and queue metrics (admin client required).")
		return true
	case "prune":
		fmt.Println("Usage: client [global options] prune [flags]")
		fmt.Println("\nApply GFS version retention rules to backup.db and mark unreferenced blobs deleted on the server.")
		fmt.Println("\nOptions (override retention: in client.yaml):")
		fmt.Println("  --dry-run                Preview versions and server blobs to prune without deleting anything")
		fmt.Println("  --keep-all               Keep all historical file versions (only prune orphaned server blobs)")
		fmt.Println("  --keep-last int          Keep the newest N versions of each file (default 1)")
		fmt.Println("  --keep-daily int         Keep 1 version/day for the last N days with changes (default 7)")
		fmt.Println("  --keep-weekly int        Keep 1 version/week for the last N ISO weeks with changes (default 4)")
		fmt.Println("  --keep-monthly int       Keep 1 version/month for the last N months with changes (default 12)")
		fmt.Println("  --keep-yearly int        Keep 1 version/year for the last N years with changes (default 3)")
		fmt.Println("  --keep-deleted-days int  Days to retain deleted files before expiring (default 30; 0 = keep forever)")
		return true
	case "reset":
		fmt.Println("Usage: client [global options] reset")
		fmt.Println("\nClear local dedup cache and mtimes to force a full re-scan and re-offer on the next backup.")
		return true
	case "addpeer":
		fmt.Println("Usage: client [global options] addpeer <multiaddr_or_address:port>")
		fmt.Println("\nAdd a remote P2P storage peer on the server (admin client required).")
		return true
	case "updatepeer":
		fmt.Println("Usage: client [global options] updatepeer <id> <status> [--max=GB]")
		fmt.Println("\nUpdate a remote peer's status ('trusted', 'untrusted', 'blocked') and optional quota (admin client required).")
		return true
	case "listpeers":
		fmt.Println("Usage: client [global options] listpeers")
		fmt.Println("\nList tracked P2P storage peers and their metrics (admin client required).")
		return true
	case "addclient":
		fmt.Println("Usage: client [global options] addclient <public_key_hex> <status> [--max=GB]")
		fmt.Println("\nManually authorize a client by ECDSA P-384 public key (admin client required). --max=0 means unlimited.")
		return true
	case "updateclient":
		fmt.Println("Usage: client [global options] updateclient <id> <status> [--max=GB]")
		fmt.Println("\nUpdate an existing client's status ('trusted', 'pending', 'blocked') and optional quota in GB (0 = unlimited; admin client required).")
		return true
	case "undelete":
		fmt.Println("Usage: client [global options] undelete <client_id> [--since 7d]")
		fmt.Println("\nCancel soft-deletions (e.g., after a ransomware prune) for a client within the retention window (admin client required).")
		fmt.Println("Restores both unique and shared deduplicated blob ownership without changing the client's status (e.g., stays 'blocked').")
		fmt.Println("\nOptions:")
		fmt.Println("  --since string  Only restore blobs deleted within this window (e.g., 7d, 24h, 30m; omit to restore all retained blobs)")
		return true
	case "purgeclient":
		fmt.Println("Usage: client [global options] purgeclient <client_id>")
		fmt.Println("\nBlock a decommissioned or abandoned client and soft-delete all of its owned blobs (including metadata bundles) (admin client required).")
		fmt.Println("Deduplicated blobs still owned by other clients in the same host group are preserved.")
		fmt.Println("Blobs remain recoverable via 'client undelete <client_id>' until keep_deleted_minutes expires and GC reclaims their shards.")
		return true
	case "listclients":
		fmt.Println("Usage: client [global options] listclients")
		fmt.Println("\nList all known backup clients, status, and storage usage (admin client required).")
		return true
	case "keygen":
		fmt.Println("Usage: client keygen")
		fmt.Println("\nGenerate a new 24-word BIP-39 recovery mnemonic and display its derived P-384 and ML-DSA-87 keys.")
		return true
	case "gen-shared-key":
		fmt.Println("Usage: client gen-shared-key")
		fmt.Println("\nGenerate a random 256-bit hex key for crypto.shared_key.")
		return true
	case "identity":
		fmt.Println("Usage: client [global options] identity")
		fmt.Println("\nDisplay the ECDSA P-384 and ML-DSA-87 public keys derived from client.yaml (or -mnemonic / -host-key).")
		return true
	default:
		return false
	}
}

// parseSinceDuration parses durations like "7d", "24h", "30m", "90s".
func parseSinceDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	if strings.HasSuffix(s, "d") {
		daysStr := strings.TrimSuffix(s, "d")
		days, err := strconv.ParseFloat(daysStr, 64)
		if err != nil || days <= 0 {
			return 0, fmt.Errorf("invalid day count %q", s)
		}
		return time.Duration(days * float64(24*time.Hour)), nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("duration must be positive")
	}
	return d, nil
}
