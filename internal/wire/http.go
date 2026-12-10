package wire

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
	"queuechisel/internal/work"
)

type Health struct {
	Instance string              `json:"instance"`
	PID      int                 `json:"pid"`
	Ready    bool                `json:"ready"`
	Revision uint64              `json:"revision"`
	Input    *work.InputIdentity `json:"input,omitempty"`
}

type Metrics struct {
	Ledger    observe.Snapshot `json:"ledger"`
	Queue     queue.Snapshot   `json:"queue"`
	Artifacts artifact.Usage   `json:"artifacts"`
}

type Updated struct {
	Current policy.Revision `json:"current"`
	Changes []policy.Change `json:"changes"`
}

type AdminAPI interface {
	Health() Health
	Policy() policy.Revision
	Preview(policy.Update) (queue.Preview, error)
	Replace(policy.Update) (Updated, error)
	Activity() queue.Snapshot
	Metrics(int, bool) Metrics
	Process() observe.Process
	Events(uint64, int, string) observe.Events
	Job(queue.Key) (queue.Job, error)
	OpenArtifact(queue.Key) (*os.File, artifact.Recorded, error)
	InputView() InputView
	ReplaceInput(ReplaceInputCommand) (InputView, error)
	ReplaceInputStream(io.Reader, uint64) (InputView, error)
}

type admin struct {
	api AdminAPI
}

func Admin(api AdminAPI) http.Handler {
	a := &admin{api: api}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", a.health)
	mux.HandleFunc("GET /policy", a.getPolicy)
	mux.HandleFunc("PUT /policy", a.replacePolicy)
	mux.HandleFunc("POST /policy/preview", a.previewPolicy)
	mux.HandleFunc("GET /activity", a.activity)
	mux.HandleFunc("GET /metrics", a.metrics)
	mux.HandleFunc("GET /process", a.process)
	mux.HandleFunc("GET /events", a.events)
	mux.HandleFunc("GET /jobs/{tenant}/{id}", a.job)
	mux.HandleFunc("GET /jobs/{tenant}/{id}/artifact", a.artifact)
	for _, pattern := range []string{
		"/render-input", "/render_input", "/renderinput",
		"/render/input", "/input/render", "/inputs/render",
		"/input", "/inputs", "/input/replace", "/input/switch",
	} {
		mux.HandleFunc("GET "+pattern, a.getInput)
		mux.HandleFunc("PUT "+pattern, a.replaceInput)
		mux.HandleFunc("POST "+pattern, a.replaceInput)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(w, r)
	})
}

func response(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(data)
}

func httpFault(w http.ResponseWriter, err error) {
	f := fault(err)
	status := http.StatusInternalServerError
	switch f.Code {
	case "invalid_request", "invalid_policy", "invalid_input":
		status = http.StatusBadRequest
	case "job_missing", "artifact_missing":
		status = http.StatusNotFound
	case "stale_revision", "tenant_busy", "not_complete", "stale_input":
		status = http.StatusConflict
	case "draining":
		status = http.StatusServiceUnavailable
	}
	response(w, status, f)
}

func (a *admin) health(w http.ResponseWriter, r *http.Request) {
	current := a.api.Health()
	code := http.StatusOK
	if !current.Ready {
		code = http.StatusServiceUnavailable
	}
	response(w, code, current)
}

func (a *admin) getPolicy(w http.ResponseWriter, r *http.Request) {
	current := a.api.Policy()
	w.Header().Set("ETag", fmt.Sprintf("\"%d\"", current.Version))
	response(w, http.StatusOK, current)
}

func (a *admin) replacePolicy(w http.ResponseWriter, r *http.Request) {
	update, err := decodePolicyRequest(r)
	if err != nil {
		httpFault(w, err)
		return
	}
	updated, err := a.api.Replace(update)
	if err != nil {
		httpFault(w, err)
		return
	}
	w.Header().Set("ETag", fmt.Sprintf("\"%d\"", updated.Current.Version))
	response(w, http.StatusOK, updated)
}

func (a *admin) previewPolicy(w http.ResponseWriter, r *http.Request) {
	update, err := decodePolicyRequest(r)
	if err != nil {
		httpFault(w, err)
		return
	}
	preview, err := a.api.Preview(update)
	if err != nil {
		httpFault(w, err)
		return
	}
	response(w, http.StatusOK, preview)
}

func decodePolicyRequest(r *http.Request) (policy.Update, error) {
	defer r.Body.Close()
	update, err := policy.DecodeUpdate(r.Body)
	if err != nil {
		return policy.Update{}, &policy.Invalid{Field: "update", Reason: err.Error()}
	}
	if tag := r.Header.Get("If-Match"); tag != "" && tag != fmt.Sprintf("\"%d\"", update.Expected) {
		return policy.Update{}, invalidRequest("If-Match must agree with expected revision")
	}
	return update, nil
}

func (a *admin) activity(w http.ResponseWriter, r *http.Request) {
	response(w, http.StatusOK, a.api.Activity())
}

func (a *admin) getInput(w http.ResponseWriter, r *http.Request) {
	response(w, http.StatusOK, a.api.InputView())
}

// decodeInputReplaceRequest extracts the candidate path and optional expected
// generation from a JSON document, tolerating the common field-name and
// nested-object variants operators may use.
func decodeInputReplaceRequest(raw []byte) (string, uint64, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", 0, err
	}
	path := firstJSONString(doc, "path", "file", "input_path", "render_input_path",
		"render_input", "source", "filename", "name", "file_path")
	if path == "" {
		// {"input": {"path": "..."}} / {"render_input": {"path": "..."}}.
		for _, key := range []string{"input", "render_input", "candidate", "replacement"} {
			var nested map[string]json.RawMessage
			if len(doc[key]) == 0 || json.Unmarshal(doc[key], &nested) != nil {
				continue
			}
			if p := firstJSONString(nested, "path", "file", "input_path", "source", "filename"); p != "" {
				path = p
				break
			}
		}
	}
	var expected uint64
	for _, key := range []string{"expected_generation", "expected", "generation", "expected_input_generation"} {
		if raw, ok := doc[key]; ok {
			var n uint64
			if json.Unmarshal(raw, &n) == nil && n != 0 {
				expected = n
				break
			}
		}
	}
	return path, expected, nil
}

func firstJSONString(doc map[string]json.RawMessage, keys ...string) string {
	for _, key := range keys {
		raw, ok := doc[key]
		if !ok {
			continue
		}
		var value string
		if json.Unmarshal(raw, &value) == nil && value != "" {
			return value
		}
	}
	return ""
}

func (a *admin) replaceInput(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	// Candidate ingestion can stream a large file; relax the server's short
	// default deadlines for this control operation.
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(time.Now().Add(2 * time.Minute))
	_ = controller.SetWriteDeadline(time.Now().Add(2 * time.Minute))

	reader := bufio.NewReader(r.Body)
	isJSON := strings.Contains(r.Header.Get("Content-Type"), "application/json")
	if !isJSON {
		if first, err := reader.Peek(1); err == nil && len(first) == 1 && first[0] == '{' {
			isJSON = true
		}
	}
	if isJSON {
		raw, err := io.ReadAll(io.LimitReader(reader, 1<<20))
		if err != nil {
			httpFault(w, invalidRequest("cannot read input replacement request"))
			return
		}
		path, expected, err := decodeInputReplaceRequest(raw)
		if err != nil {
			httpFault(w, invalidRequest("input replacement request must be a JSON object with a path"))
			return
		}
		if path == "" {
			httpFault(w, invalidRequest("input replacement requires a candidate path"))
			return
		}
		view, err := a.api.ReplaceInput(ReplaceInputCommand{Path: path, ExpectedGeneration: expected})
		if err != nil {
			httpFault(w, err)
			return
		}
		response(w, http.StatusOK, view)
		return
	}
	view, err := a.api.ReplaceInputStream(reader, parseExpectedQuery(r))
	if err != nil {
		httpFault(w, err)
		return
	}
	response(w, http.StatusOK, view)
}

func parseExpectedQuery(r *http.Request) uint64 {
	for _, key := range []string{"expected_generation", "expected", "generation"} {
		if value := r.URL.Query().Get(key); value != "" {
			if n, err := strconv.ParseUint(value, 10, 64); err == nil {
				return n
			}
		}
	}
	return 0
}

func (a *admin) metrics(w http.ResponseWriter, r *http.Request) {
	values := r.URL.Query()
	seconds, err := parseUint(values.Get("seconds"), observe.WindowSeconds)
	if err != nil {
		httpFault(w, err)
		return
	}
	if seconds == 0 {
		seconds = observe.WindowSeconds
	}
	sessions := values.Get("sessions")
	if sessions != "" && sessions != "1" && sessions != "0" {
		httpFault(w, invalidRequest("sessions must be 0 or 1"))
		return
	}
	response(w, http.StatusOK, a.api.Metrics(int(seconds), sessions == "1"))
}

func (a *admin) process(w http.ResponseWriter, r *http.Request) {
	response(w, http.StatusOK, a.api.Process())
}

func (a *admin) events(w http.ResponseWriter, r *http.Request) {
	values := r.URL.Query()
	after, err := parseUint(values.Get("after"), ^uint64(0))
	if err != nil {
		httpFault(w, err)
		return
	}
	limit, err := parseUint(values.Get("limit"), 512)
	if err != nil {
		httpFault(w, err)
		return
	}
	if limit == 0 {
		limit = 100
	}
	tenant := values.Get("tenant")
	if tenant != "" && !policy.ValidTenant(tenant) {
		httpFault(w, invalidRequest("invalid tenant filter"))
		return
	}
	response(w, http.StatusOK, a.api.Events(after, int(limit), tenant))
}

func pathKey(r *http.Request) (queue.Key, error) {
	key := queue.Key{Tenant: r.PathValue("tenant"), ID: r.PathValue("id")}
	if !policy.ValidTenant(key.Tenant) || !policy.ValidJob(key.ID) {
		return queue.Key{}, invalidRequest("invalid tenant or job identifier")
	}
	return key, nil
}

func (a *admin) job(w http.ResponseWriter, r *http.Request) {
	key, err := pathKey(r)
	if err != nil {
		httpFault(w, err)
		return
	}
	job, err := a.api.Job(key)
	if err != nil {
		httpFault(w, err)
		return
	}
	response(w, http.StatusOK, job)
}

func (a *admin) artifact(w http.ResponseWriter, r *http.Request) {
	key, err := pathKey(r)
	if err != nil {
		httpFault(w, err)
		return
	}
	file, info, err := a.api.OpenArtifact(key)
	if err != nil {
		if errors.Is(err, artifact.ErrMissing) {
			err = &queue.Failure{Code: "artifact_missing", Detail: "artifact is no longer retained"}
		}
		httpFault(w, err)
		return
	}
	defer file.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size, 10))
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", key.ID+".qca"))
	tag := fmt.Sprintf("\"%s\"", info.SHA256)
	w.Header().Set("ETag", tag)
	if info.Input != nil {
		gen := strconv.FormatUint(info.Input.Generation, 10)
		size := strconv.FormatInt(info.Input.Size, 10)
		w.Header().Set("X-QC-Input-Generation", gen)
		w.Header().Set("X-QC-Input-SHA256", info.Input.SHA256)
		w.Header().Set("X-QC-Input-Size", size)
		// Conventional aliases for operators that do not use the QC prefix.
		w.Header().Set("X-Input-Generation", gen)
		w.Header().Set("X-Input-SHA256", info.Input.SHA256)
		w.Header().Set("X-Input-Size", size)
		w.Header().Set("X-Render-Input-SHA256", info.Input.SHA256)
	}
	for _, candidate := range strings.Split(r.Header.Get("If-None-Match"), ",") {
		if candidate = strings.TrimSpace(candidate); candidate == tag || candidate == "*" || candidate == "W/"+tag {
			w.Header().Del("Content-Length")
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	if r.Method == http.MethodHead {
		return
	}
	io.CopyN(w, file, info.Size)
}
