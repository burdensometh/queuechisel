package wire

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"

	"queuechisel/internal/artifact"
	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
)

type Health struct {
	Instance string           `json:"instance"`
	PID      int              `json:"pid"`
	Ready    bool             `json:"ready"`
	Revision uint64           `json:"revision"`
	Drain    *queue.DrainInfo `json:"drain,omitempty"`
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
	StartDrain(queue.DrainOptions) (queue.DrainInfo, error)
	DrainStatus() (queue.DrainInfo, bool)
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
	mux.HandleFunc("GET /drain", a.drainStatus)
	mux.HandleFunc("POST /drain", a.startDrain)
	mux.HandleFunc("GET /drain/status", a.drainStatus)
	mux.HandleFunc("POST /drain/start", a.startDrain)
	mux.HandleFunc("GET /control/drain", a.drainStatus)
	mux.HandleFunc("POST /control/drain", a.startDrain)
	mux.HandleFunc("GET /api/drain", a.drainStatus)
	mux.HandleFunc("POST /api/drain", a.startDrain)
	mux.HandleFunc("GET /jobs/{tenant}/{id}", a.job)
	mux.HandleFunc("GET /jobs/{tenant}/{id}/artifact", a.artifact)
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
	case "invalid_request", "invalid_policy":
		status = http.StatusBadRequest
	case "job_missing", "artifact_missing":
		status = http.StatusNotFound
	case "stale_revision", "tenant_busy", "not_complete":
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
