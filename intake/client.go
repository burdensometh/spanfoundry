package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	base *url.URL
	http *http.Client
}

type Rejection struct {
	Status              int
	Code                string
	Message             string
	CommittedGeneration uint64
}

func (e *Rejection) Error() string {
	if e.CommittedGeneration != 0 {
		return fmt.Sprintf("collector status %d (%s), generation %d: %s",
			e.Status, e.Code, e.CommittedGeneration, e.Message)
	}
	return fmt.Sprintf("collector status %d (%s): %s", e.Status, e.Code, e.Message)
}

func NewClient(endpoint string, httpClient *http.Client) (*Client, error) {
	base, err := url.Parse(endpoint)
	if err != nil || base.Hostname() == "" || base.User != nil ||
		(base.Scheme != "http" && base.Scheme != "https") ||
		(base.Path != "" && base.Path != "/") || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("collector endpoint requires a bare HTTP or HTTPS origin")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	copy := *httpClient
	copy.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{base: base, http: &copy}, nil
}

func (c *Client) Submit(ctx context.Context, batch Batch) (Receipt, error) {
	if err := batch.Validate(); err != nil {
		return Receipt{}, err
	}
	data, err := json.Marshal(batch)
	if err != nil {
		return Receipt{}, err
	}
	if len(data) > MaxBodyBytes {
		return Receipt{}, errors.New("batch exceeds request size")
	}
	response, err := c.post(ctx, "/v1/batches", bytes.NewReader(data), "", 0)
	if err != nil {
		return Receipt{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated && response.StatusCode != http.StatusAccepted {
		return Receipt{}, rejection(response)
	}
	var receipt Receipt
	if err := DecodeJSON(http.MaxBytesReader(nil, response.Body, 32<<10), &receipt); err != nil {
		return Receipt{}, err
	}
	if receipt.Source != batch.Source || receipt.Sequence != batch.Sequence ||
		receipt.Generation == 0 || receipt.Accepted < 0 || receipt.Repeated < 0 ||
		receipt.Accepted > len(batch.Spans) || receipt.Repeated != len(batch.Spans)-receipt.Accepted {
		return Receipt{}, errors.New("invalid collector receipt")
	}
	if response.StatusCode == http.StatusAccepted {
		receipt.Held = true
	}
	return receipt, nil
}

func (c *Client) SubmitOTLP(ctx context.Context, batch Batch) (Receipt, error) {
	if err := batch.Validate(); err != nil {
		return Receipt{}, err
	}
	data, err := encodeOTLP(batch)
	if err != nil {
		return Receipt{}, err
	}
	if len(data) > MaxBodyBytes {
		return Receipt{}, errors.New("OTLP batch exceeds request size")
	}
	response, err := c.post(ctx, "/v1/traces", bytes.NewReader(data), batch.Source, batch.Sequence)
	if err != nil {
		return Receipt{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return Receipt{}, rejection(response)
	}
	if err := DecodeJSON(http.MaxBytesReader(nil, response.Body, 32<<10), &struct{}{}); err != nil {
		return Receipt{}, err
	}
	return readOTLPReceipt(response, batch)
}

func (c *Client) post(ctx context.Context, path string, data io.Reader, source string, seq uint64) (*http.Response, error) {
	endpoint := *c.base
	endpoint.Path = path
	endpoint.RawPath = ""
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), data)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	if source != "" {
		request.Header.Set("X-SpanFoundry-Source", source)
		request.Header.Set("X-SpanFoundry-Sequence", strconv.FormatUint(seq, 10))
	}
	return c.http.Do(request)
}

func rejection(response *http.Response) error {
	var body struct {
		Code                string `json:"code"`
		Message             string `json:"message"`
		CommittedGeneration uint64 `json:"committedGeneration"`
	}
	_ = json.NewDecoder(io.LimitReader(response.Body, 32<<10)).Decode(&body)
	if body.Code == "" {
		body.Code = "unexpected_status"
	}
	if body.Message == "" {
		body.Message = strings.TrimSpace(response.Status)
	}
	return &Rejection{
		Status: response.StatusCode, Code: body.Code, Message: body.Message,
		CommittedGeneration: body.CommittedGeneration,
	}
}

func readOTLPReceipt(response *http.Response, batch Batch) (Receipt, error) {
	generation, genErr := strconv.ParseUint(response.Header.Get("X-SpanFoundry-Generation"), 10, 64)
	accepted, countErr := strconv.Atoi(response.Header.Get("X-SpanFoundry-Accepted"))
	repeated, duplicateErr := strconv.Atoi(response.Header.Get("X-SpanFoundry-Repeated"))
	if genErr != nil || countErr != nil || duplicateErr != nil || generation == 0 ||
		accepted < 0 || accepted > len(batch.Spans) || repeated != len(batch.Spans)-accepted {
		return Receipt{}, errors.New("invalid OTLP receipt headers")
	}
	return Receipt{
		Source: batch.Source, Sequence: batch.Sequence, Generation: generation,
		Accepted: accepted, Repeated: repeated,
		Held: response.Header.Get("X-SpanFoundry-Held") == "true",
	}, nil
}
