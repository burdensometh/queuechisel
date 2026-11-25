package wire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"queuechisel/internal/artifact"
	"queuechisel/internal/observe"
	"queuechisel/internal/policy"
	"queuechisel/internal/queue"
)

const maxOperatorJSON = 3 << 20

type Operator struct {
	base   *url.URL
	client *http.Client
}

func NewOperator(address string, timeout time.Duration) (*Operator, error) {
	base, err := url.Parse(address)
	if err != nil {
		return nil, err
	}
	if base.Scheme != "http" || base.User != nil || base.RawQuery != "" || base.Fragment != "" || (base.Path != "" && base.Path != "/") {
		return nil, errors.New("a plain loopback HTTP URL is required")
	}
	if err := localAddress(base.Host); err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 4
	return &Operator{base: base, client: &http.Client{
		Timeout:       timeout,
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (op *Operator) Close() {
	op.client.CloseIdleConnections()
}

func (op *Operator) Health(ctx context.Context) (Health, error) {
	var result Health
	err := op.read(ctx, "/health", &result)
	return result, err
}

func (op *Operator) Metrics(ctx context.Context) (Metrics, error) {
	var result Metrics
	err := op.read(ctx, "/metrics", &result)
	return result, err
}

func (op *Operator) Process(ctx context.Context) (observe.Process, error) {
	var result observe.Process
	err := op.read(ctx, "/process", &result)
	return result, err
}

func (op *Operator) VerifyArtifact(ctx context.Context, job queue.Job) (artifact.Inspection, error) {
	if job.State != queue.Succeeded || job.Artifact == nil {
		return artifact.Inspection{}, errors.New("receipt contains no successful artifact")
	}
	if !policy.ValidTenant(job.Tenant) || !policy.ValidJob(job.ID) {
		return artifact.Inspection{}, errors.New("invalid work identity")
	}
	if err := job.Spec.Validate(); err != nil {
		return artifact.Inspection{}, err
	}
	if job.Artifact.Size != artifact.ExpectedSize(job.Spec) {
		return artifact.Inspection{}, errors.New("artifact size differs from the receipt")
	}
	var inspection artifact.Inspection
	err := op.readBody(ctx, "/jobs/"+job.Tenant+"/"+job.ID+"/artifact", job.Artifact.Size, func(body *progressReader) error {
		var inner error
		inspection, inner = artifact.Inspect(body)
		return inner
	})
	if err != nil {
		return artifact.Inspection{}, err
	}
	if inspection.Header.Serial != job.Serial || inspection.Header.Spec != job.Spec || inspection.SHA256 != job.Artifact.SHA256 {
		return artifact.Inspection{}, errors.New("downloaded artifact disagrees with receipt")
	}
	return inspection, nil
}

func (op *Operator) read(ctx context.Context, path string, value any) error {
	res, err := op.get(ctx, path)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxOperatorJSON+1))
	if err != nil {
		return err
	}
	if len(data) > maxOperatorJSON {
		return errors.New("operations response exceeds read limit")
	}
	return json.Unmarshal(data, value)
}

func (op *Operator) get(ctx context.Context, path string) (*http.Response, error) {
	target := *op.base
	target.Path = path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, err
	}
	res, err := op.client.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode == http.StatusOK {
		return res, nil
	}
	defer res.Body.Close()
	var fault Fault
	if err := json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&fault); err == nil && fault.Code != "" {
		return nil, &RemoteError{Fault: fault}
	}
	return nil, fmt.Errorf("operations server returned %s", res.Status)
}
