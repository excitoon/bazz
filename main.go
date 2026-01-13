package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Single-command Remote Execution client.
//
// Contract (high level):
// - Uploads input files to CAS under a computed input-root prefix.
// - Executes a command remotely.
// - Downloads declared output files from CAS and writes them into the current directory,
//   preserving paths relative to the computed output-prefix.
//
// Assumptions:
// - The given gRPC address serves `RemoteExecution`, `ActionCache`, and `ContentAddressableStorage`.
// - The remote supports Tree in CAS for the input root.
// - Output files are returned via `ActionResult.OutputFiles` with Digests.

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error {
	if v == "" {
		return nil
	}
	// Support comma-separated and repeatable flags.
	for _, part := range strings.Split(v, ",") {
		p := strings.TrimSpace(part)
		if p != "" {
			*s = append(*s, p)
		}
	}
	return nil
}

type kvList []string

func (k *kvList) String() string { return strings.Join(*k, ",") }
func (k *kvList) Set(v string) error {
	if v == "" {
		return nil
	}
	*k = append(*k, v)
	return nil
}

type casClient struct {
	cas remoteexecution.ContentAddressableStorageClient
}

func main() {
	var (
		addr          = flag.String("address", "", "gRPC address of remote executor (`host:port`)")
		instance      = flag.String("instance", "", "remote instance name (optional)")
		tlsCertPath   = flag.String("tls-certificate", "", "path to PEM certificate to trust for TLS (optional; if empty uses insecure)")
		tlsServer     = flag.String("tls-server-name", "", "TLS server name override (optional)")
		tlsSkipVerify = flag.Bool("tls-insecure-skip-verify", false, "skip server certificate hostname/SAN verification (allows legacy CN-only certs; insecure)")

		inputs  = stringList{}
		outputs = stringList{}
		workDir = flag.String("working-directory", "", "remote working directory (optional, relative to input root)")

		env kvList

		timeout = flag.Duration("timeout", 10*time.Minute, "execution timeout")

		dryRun = flag.Bool("dry-run", false, "print computed prefixes and planned actions without network calls")
	)

	flag.Var(&inputs, "input", "input file (repeatable or comma-separated)")
	flag.Var(&outputs, "output", "output file (repeatable or comma-separated)")
	flag.Var(&env, "environment", "environment var KEY=VALUE (repeatable)")

	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s -address host:port [-tls-certificate ca.pem] -input a -input b -output x -output y -- command [arguments...]\n\n", os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()

	cmdArgs := flag.Args()
	if *addr == "" {
		exitf("-address is required")
	}
	if len(cmdArgs) == 0 {
		exitf("command is required after --")
	}

	inPrefix, err := mostCommonDir(inputs)
	if err != nil {
		exitErr(err)
	}
	outPrefix, err := mostCommonDir(outputs)
	if err != nil {
		exitErr(err)
	}

	if *dryRun {
		fmt.Printf("input prefix:  %s\n", inPrefix)
		fmt.Printf("output prefix: %s\n", outPrefix)
		fmt.Printf("command:       %q\n", cmdArgs)
		fmt.Printf("environment:   %v\n", []string(env))
		return
	}

	ctx := context.Background()
	conn, err := dialExecutor(*addr, *tlsCertPath, *tlsServer, *tlsSkipVerify)
	if err != nil {
		exitErr(err)
	}
	defer conn.Close()

	execClient := remoteexecution.NewExecutionClient(conn)
	acClient := remoteexecution.NewActionCacheClient(conn)
	cas := casClient{cas: remoteexecution.NewContentAddressableStorageClient(conn)}

	// Build input root Tree and upload all needed objects.
	tree, rootDigest, blobs, err := buildInputTree(inPrefix, inputs)
	if err != nil {
		exitErr(err)
	}

	// Upload file blobs.
	if err := uploadMissingBlobs(ctx, cas, *instance, blobs); err != nil {
		exitErr(err)
	}
	// Upload the Tree proto (some servers use it to materialize the input root quickly),
	// but Action.InputRootDigest must always point to the *root Directory* digest.
	bt, err := proto.Marshal(tree)
	if err != nil {
		exitErr(err)
	}
	treeDigest := digestBytes(bt)
	if err := uploadMissingBlobs(ctx, cas, *instance, map[string][]byte{treeDigestKey(treeDigest): bt}); err != nil {
		exitErr(err)
	}

	commandPb, err := buildCommand(cmdArgs, *workDir, env, outputs)
	if err != nil {
		exitErr(err)
	}
	commandBytes, err := proto.Marshal(commandPb)
	if err != nil {
		exitErr(err)
	}
	commandDigest := digestBytes(commandBytes)
	if err := uploadMissingBlobs(ctx, cas, *instance, map[string][]byte{treeDigestKey(commandDigest): commandBytes}); err != nil {
		exitErr(err)
	}

	actionPb := &remoteexecution.Action{
		CommandDigest:   commandDigest,
		InputRootDigest: rootDigest,
		Timeout:         durationpb.New(*timeout),
		DoNotCache:      false,
	}
	actionBytes, err := proto.Marshal(actionPb)
	if err != nil {
		exitErr(err)
	}
	actionDigest := digestBytes(actionBytes)
	if err := uploadMissingBlobs(ctx, cas, *instance, map[string][]byte{treeDigestKey(actionDigest): actionBytes}); err != nil {
		exitErr(err)
	}

	// Try ActionCache first.
	ar, err := acClient.GetActionResult(ctx, &remoteexecution.GetActionResultRequest{
		InstanceName: *instance,
		ActionDigest: actionDigest,
		InlineStdout: true,
		InlineStderr: true,
	})
	if err != nil {
		// Cache miss isn't necessarily returned as NotFound by every server; proceed to execute regardless.
		ar = nil
	}

	if ar == nil {
		ar, err = executeAction(ctx, execClient, *instance, actionDigest)
		if err != nil {
			exitErr(err)
		}
	}

	if len(ar.StdoutRaw) > 0 {
		os.Stdout.Write(ar.StdoutRaw)
	}
	if len(ar.StderrRaw) > 0 {
		os.Stderr.Write(ar.StderrRaw)
	}
	if ar.ExitCode != 0 {
		exitf("remote command failed with exit code %d", ar.ExitCode)
	}

	// Download outputs requested.
	if len(outputs) == 0 {
		_ = rootDigest
		return
	}

	outMap := map[string]*remoteexecution.Digest{}
	for _, of := range ar.OutputFiles {
		if of.Path != "" && of.Digest != nil {
			outMap[filepath.ToSlash(of.Path)] = of.Digest
		}
	}
	for _, sl := range ar.OutputFileSymlinks {
		if sl.Path != "" && sl.Target != "" {
			// If the server reports symlinks instead of file digests, we can't materialize
			// the file bytes here without extra metadata. Still, include it so the error
			// message can indicate it's a symlink.
			// (Future: resolve target if it also appears in OutputFiles.)
			outMap[filepath.ToSlash(sl.Path)] = nil
		}
	}

	for _, out := range outputs {
		// We interpret the user's output list as paths as produced by the command.
		want := filepath.ToSlash(strings.TrimPrefix(filepath.Clean(out), string(filepath.Separator)))
		d, ok := outMap[want]
		if !ok {
			// Some servers set OutputFile.Path relative; if user provided with prefix, try stripping common prefix.
			alt := strings.TrimPrefix(want, filepath.ToSlash(outPrefix)+"/")
			d, ok = outMap[alt]
			want = alt
		}
		if !ok {
			exitf("output %q not found in ActionResult (output_files=%d output_file_symlinks=%d)", out, len(ar.OutputFiles), len(ar.OutputFileSymlinks))
		}
		if d == nil {
			exitf("output %q was reported as a symlink (no digest available); this client currently only downloads regular files", out)
		}

		rel := want
		if outPrefix != "" {
			rel = strings.TrimPrefix(rel, filepath.ToSlash(outPrefix)+"/")
		}
		dest := filepath.FromSlash(rel)
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			exitErr(err)
		}
		data, err := readBlob(ctx, cas, *instance, d)
		if err != nil {
			exitErr(err)
		}
		if err := os.WriteFile(dest, data, 0o644); err != nil {
			exitErr(err)
		}
	}

	_ = rootDigest // kept for debugging/future (Tree root digest)
}

func exitf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", a...)
	os.Exit(2)
}

func exitErr(err error) {
	exitf("error: %v", err)
}

func dialExecutor(addr, tlsCertPath, serverName string, insecureSkipVerify bool) (*grpc.ClientConn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if tlsCertPath == "" {
		return grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	pem, err := os.ReadFile(tlsCertPath)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if ok := pool.AppendCertsFromPEM(pem); !ok {
		return nil, fmt.Errorf("failed to parse PEM in %s", tlsCertPath)
	}
	cfg := &tls.Config{RootCAs: pool}
	if serverName != "" {
		cfg.ServerName = serverName
	}
	// When connecting to servers that still present CN-only certificates (no SAN),
	// Go rejects them during hostname verification. This flag disables that check.
	// WARNING: this is insecure; use only for testing or if you understand the risks.
	if insecureSkipVerify {
		cfg.InsecureSkipVerify = true
	}
	creds := credentials.NewTLS(cfg)
	return grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(creds))
}

func mostCommonDir(paths []string) (string, error) {
	counts := map[string]int{}
	for _, p := range paths {
		c := filepath.Clean(p)
		if c == "." || c == string(filepath.Separator) {
			continue
		}
		d := filepath.Dir(c)
		if d == "." {
			d = ""
		}
		counts[filepath.Clean(d)]++
	}
	if len(counts) == 0 {
		return "", nil
	}
	best := ""
	bestN := -1
	for d, n := range counts {
		if n > bestN || (n == bestN && len(d) > len(best)) {
			best = d
			bestN = n
		}
	}
	if best == "." {
		best = ""
	}
	return best, nil
}

type fileInfo struct {
	rel  string // slash-separated
	data []byte
	dig  *remoteexecution.Digest
	mode uint32
}

func buildInputTree(prefix string, inputs []string) (*remoteexecution.Tree, *remoteexecution.Digest, map[string][]byte, error) {
	if len(inputs) == 0 {
		// Empty input root.
		root := &remoteexecution.Directory{}
		rootBytes, err := proto.Marshal(root)
		if err != nil {
			return nil, nil, nil, err
		}
		rootDig := digestBytes(rootBytes)
		blobs := map[string][]byte{treeDigestKey(rootDig): rootBytes}
		tree := &remoteexecution.Tree{Root: root}
		return tree, rootDig, blobs, nil
	}

	// Gather files and build directory protos bottom-up.
	files := make([]fileInfo, 0, len(inputs))
	blobs := map[string][]byte{} // key: hexhash/size

	for _, in := range inputs {
		p := filepath.Clean(in)
		st, err := os.Stat(p)
		if err != nil {
			return nil, nil, nil, err
		}
		if st.IsDir() {
			return nil, nil, nil, fmt.Errorf("input %q is a directory; only files supported", in)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, nil, nil, err
		}
		d := digestBytes(b)
		// If prefix is empty, Rel would produce a path relative to CWD, which is not what we want.
		// In that case, treat each input as already relative (or absolute but allowed) and just clean it.
		var rel string
		if prefix == "" {
			rel = p
			if filepath.IsAbs(rel) {
				// Keep absolute inputs out of the remote input root unless the user provided a real prefix.
				return nil, nil, nil, fmt.Errorf("input %q is absolute; provide a common prefix directory via your -input paths", p)
			}
		} else {
			r, err := filepath.Rel(prefix, p)
			if err != nil {
				return nil, nil, nil, err
			}
			rel = r
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(rel, "../") || rel == ".." {
			return nil, nil, nil, fmt.Errorf("input %q is not under prefix %q", p, prefix)
		}
		mode := modeFromFileInfo(st)
		files = append(files, fileInfo{rel: rel, data: b, dig: d, mode: mode})
		blobs[treeDigestKey(d)] = b
	}

	// Directory graph: map dirPath -> Directory proto under that path.
	dirs := map[string]*remoteexecution.Directory{}
	dirs[""] = &remoteexecution.Directory{}

	// Ensure directories exist.
	for _, f := range files {
		dir := filepath.ToSlash(filepath.Dir(filepath.FromSlash(f.rel)))
		if dir == "." {
			dir = ""
		}
		for {
			if _, ok := dirs[dir]; ok {
				break
			}
			dirs[dir] = &remoteexecution.Directory{}
			if dir == "" {
				break
			}
			dir = filepath.ToSlash(filepath.Dir(filepath.FromSlash(dir)))
			if dir == "." {
				dir = ""
			}
		}
	}

	// Add file nodes.
	for _, f := range files {
		d := filepath.ToSlash(filepath.Dir(filepath.FromSlash(f.rel)))
		if d == "." {
			d = ""
		}
		base := filepath.Base(filepath.FromSlash(f.rel))
		dirs[d].Files = append(dirs[d].Files, &remoteexecution.FileNode{
			Name:         base,
			Digest:       f.dig,
			IsExecutable: (f.mode & 0o111) != 0,
		})
	}

	// Deterministic ordering.
	for _, d := range dirs {
		sort.Slice(d.Files, func(i, j int) bool { return d.Files[i].Name < d.Files[j].Name })
		sort.Slice(d.Directories, func(i, j int) bool { return d.Directories[i].Name < d.Directories[j].Name })
		sort.Slice(d.Symlinks, func(i, j int) bool { return d.Symlinks[i].Name < d.Symlinks[j].Name })
	}

	// Create Tree children list.
	// REAPI Tree.Root is a Directory proto; children are other Directory protos.
	// We need to wire DirectoryNode entries with digest of serialized child Directory.
	children := []*remoteexecution.Directory{}

	// Sort dirs by path depth descending to compute child digests.
	paths := make([]string, 0, len(dirs))
	for p := range dirs {
		paths = append(paths, p)
	}
	sort.Slice(paths, func(i, j int) bool {
		a := paths[i]
		b := paths[j]
		// deeper first
		ad := strings.Count(a, "/")
		bd := strings.Count(b, "/")
		if ad != bd {
			return ad > bd
		}
		return a > b
	})

	dirDigest := map[string]*remoteexecution.Digest{}
	for _, p := range paths {
		d := dirs[p]
		// Add child directory nodes for immediate children.
		// We compute those from map after we've computed digests of deeper dirs.
		d.Directories = nil
		if p != "" {
			// ensure parent has DirectoryNode for this dir
			parent := filepath.ToSlash(filepath.Dir(filepath.FromSlash(p)))
			if parent == "." {
				parent = ""
			}
			name := filepath.Base(filepath.FromSlash(p))
			// We'll add to parent later once we know this digest.
			_ = name
			_ = parent
		}

		b, err := proto.Marshal(d)
		if err != nil {
			return nil, nil, nil, err
		}
		dig := digestBytes(b)
		dirDigest[p] = dig
		blobs[treeDigestKey(dig)] = b
		if p != "" {
			children = append(children, d)
		}
	}

	// Now fill parent DirectoryNode lists.
	// We do a second pass from shallow to deep.
	shallow := make([]string, 0, len(dirs))
	for p := range dirs {
		shallow = append(shallow, p)
	}
	sort.Slice(shallow, func(i, j int) bool {
		a := shallow[i]
		b := shallow[j]
		ad := strings.Count(a, "/")
		bd := strings.Count(b, "/")
		if ad != bd {
			return ad < bd
		}
		return a < b
	})
	for _, p := range shallow {
		if p == "" {
			continue
		}
		parent := filepath.ToSlash(filepath.Dir(filepath.FromSlash(p)))
		if parent == "." {
			parent = ""
		}
		name := filepath.Base(filepath.FromSlash(p))
		dirs[parent].Directories = append(dirs[parent].Directories, &remoteexecution.DirectoryNode{
			Name:   name,
			Digest: dirDigest[p],
		})
	}

	// Re-sort directories now that DirectoryNodes are in place.
	for _, d := range dirs {
		sort.Slice(d.Directories, func(i, j int) bool { return d.Directories[i].Name < d.Directories[j].Name })
	}

	root := dirs[""]
	rootBytes, err := proto.Marshal(root)
	if err != nil {
		return nil, nil, nil, err
	}
	rootDig := digestBytes(rootBytes)
	blobs[treeDigestKey(rootDig)] = rootBytes

	tree := &remoteexecution.Tree{Root: root, Children: children}
	return tree, rootDig, blobs, nil
}

func buildCommand(cmdArgs []string, workdir string, env kvList, outputs []string) (*remoteexecution.Command, error) {
	if len(cmdArgs) == 0 {
		return nil, errors.New("empty command")
	}
	var envs []*remoteexecution.Command_EnvironmentVariable
	for _, e := range env {
		parts := strings.SplitN(e, "=", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid -env %q, expected KEY=VALUE", e)
		}
		envs = append(envs, &remoteexecution.Command_EnvironmentVariable{Name: parts[0], Value: parts[1]})
	}
	sort.Slice(envs, func(i, j int) bool { return envs[i].Name < envs[j].Name })

	outFiles := make([]string, 0, len(outputs))
	for _, o := range outputs {
		outFiles = append(outFiles, filepath.ToSlash(filepath.Clean(o)))
	}
	sort.Strings(outFiles)

	return &remoteexecution.Command{
		Arguments:            cmdArgs,
		EnvironmentVariables: envs,
		OutputPaths:          outFiles,
		WorkingDirectory:     filepath.ToSlash(workdir),
	}, nil
}

func executeAction(ctx context.Context, execClient remoteexecution.ExecutionClient, instance string, actionDigest *remoteexecution.Digest) (*remoteexecution.ActionResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	req := &remoteexecution.ExecuteRequest{
		InstanceName:    instance,
		ActionDigest:    actionDigest,
		SkipCacheLookup: false,
	}
	stream, err := execClient.Execute(ctx, req)
	if err != nil {
		return nil, err
	}

	for {
		op, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		if op.Done {
			res := &remoteexecution.ExecuteResponse{}
			if err := op.GetResponse().UnmarshalTo(res); err != nil {
				return nil, err
			}
			if res.Status != nil && res.Status.Code != 0 {
				return nil, fmt.Errorf("remote execution status %d: %s", res.Status.Code, res.Status.Message)
			}
			if res.Result == nil {
				return nil, errors.New("execute response missing result")
			}
			return res.Result, nil
		}
		// Some servers stream progress metadata; we ignore it for now.
	}
	return nil, errors.New("execution stream ended without a done operation")
}

func uploadMissingBlobs(ctx context.Context, cas casClient, instance string, blobs map[string][]byte) error {
	// BatchUpdateBlobs is the simplest; servers may limit request size.
	// We'll chunk to avoid very large payloads.
	const maxBatchBytes = 3 << 20 // 3MiB payload limit heuristic

	type item struct {
		d *remoteexecution.Digest
		b []byte
	}
	items := make([]item, 0, len(blobs))
	for _, b := range blobs {
		d := digestBytes(b)
		items = append(items, item{d: d, b: b})
	}
	// Deterministic order for debugging.
	sort.Slice(items, func(i, j int) bool {
		ai := items[i].d.Hash + fmt.Sprintf("/%d", items[i].d.SizeBytes)
		aj := items[j].d.Hash + fmt.Sprintf("/%d", items[j].d.SizeBytes)
		return ai < aj
	})

	// Find missing.
	digests := make([]*remoteexecution.Digest, 0, len(items))
	for _, it := range items {
		digests = append(digests, it.d)
	}
	fm, err := cas.cas.FindMissingBlobs(ctx, &remoteexecution.FindMissingBlobsRequest{InstanceName: instance, BlobDigests: digests})
	if err != nil {
		return err
	}
	missing := map[string]bool{}
	for _, d := range fm.MissingBlobDigests {
		missing[treeDigestKey(d)] = true
	}
	if len(missing) == 0 {
		return nil
	}

	// Batch update in chunks.
	var batch []*remoteexecution.BatchUpdateBlobsRequest_Request
	var batchBytes int
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		resp, err := cas.cas.BatchUpdateBlobs(ctx, &remoteexecution.BatchUpdateBlobsRequest{InstanceName: instance, Requests: batch})
		if err != nil {
			return err
		}
		for _, r := range resp.Responses {
			if r.Status != nil && r.Status.Code != 0 {
				return fmt.Errorf("batch update failed for %s/%d: %s", r.Digest.GetHash(), r.Digest.GetSizeBytes(), r.Status.Message)
			}
		}
		batch = nil
		batchBytes = 0
		return nil
	}

	for _, it := range items {
		k := treeDigestKey(it.d)
		if !missing[k] {
			continue
		}
		if batchBytes+len(it.b) > maxBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, &remoteexecution.BatchUpdateBlobsRequest_Request{Digest: it.d, Data: it.b})
		batchBytes += len(it.b)
	}
	return flush()
}

func readBlob(ctx context.Context, cas casClient, instance string, d *remoteexecution.Digest) ([]byte, error) {
	if d == nil {
		return nil, errors.New("nil digest")
	}
	resp, err := cas.cas.BatchReadBlobs(ctx, &remoteexecution.BatchReadBlobsRequest{InstanceName: instance, Digests: []*remoteexecution.Digest{d}})
	if err != nil {
		return nil, err
	}
	if len(resp.Responses) != 1 {
		return nil, fmt.Errorf("unexpected BatchReadBlobs responses: %d", len(resp.Responses))
	}
	r := resp.Responses[0]
	if r.Status != nil && r.Status.Code != 0 {
		return nil, fmt.Errorf("batch read failed: %s", r.Status.Message)
	}
	return r.Data, nil
}

func digestBytes(b []byte) *remoteexecution.Digest {
	h := sha256.Sum256(b)
	return &remoteexecution.Digest{Hash: hex.EncodeToString(h[:]), SizeBytes: int64(len(b))}
}

func treeDigestKey(d *remoteexecution.Digest) string {
	if d == nil {
		return ""
	}
	return d.Hash + fmt.Sprintf("/%d", d.SizeBytes)
}

func modeFromFileInfo(st fs.FileInfo) uint32 {
	m := st.Mode()
	// Preserve execute bit only; REAPI doesn't send full mode.
	if m&0o111 != 0 {
		return 0o755
	}
	return 0o644
}

// uuid is used in some servers for action IDs / request IDs; kept to ensure module pulls a modern net stack.
var _ = uuid.Nil

// rootDigest is returned for future enhancements (like verifying input root digest usage).
var _ = bytes.MinRead
