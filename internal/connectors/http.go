package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const maxResponseBytes = 1 << 20

type endpoint struct {
	base   *url.URL
	token  string
	client *http.Client
}

func ValidateSourceURL(base string) error {
	_, err := parseSourceURL(base)
	return err
}

func parseSourceURL(base string) (*url.URL, error) {
	parsed, err := url.Parse(base)
	if err != nil || parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New("invalid source base URL")
	}
	return parsed, nil
}

func newEndpoint(base, token string, timeout time.Duration) (endpoint, error) {
	parsed, err := parseSourceURL(base)
	if err != nil {
		return endpoint{}, err
	}
	return endpoint{base: parsed, token: token, client: &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func getJSON[T any](ctx context.Context, source endpoint, path string, query url.Values) Result[T] {
	if source.base == nil {
		return failure[T](Unavailable, "HTTP source is unconfigured")
	}
	target := *source.base
	target.Path = strings.TrimRight(target.Path, "/") + path
	target.RawPath = ""
	target.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return failure[T](Error, "could not construct source request")
	}
	request.Header.Set("Accept", "application/json")
	if source.token != "" {
		request.Header.Set("Authorization", "Bearer "+source.token)
	}
	response, err := source.client.Do(request)
	if err != nil {
		return failure[T](Unavailable, "HTTP source request failed")
	}
	defer response.Body.Close()
	switch {
	case response.StatusCode == http.StatusNoContent, response.StatusCode == http.StatusNotFound,
		response.StatusCode == http.StatusRequestTimeout, response.StatusCode == http.StatusTooManyRequests,
		response.StatusCode >= 500:
		return failure[T](Unavailable, "HTTP source returned no data or is temporarily unavailable")
	case response.StatusCode < 200 || response.StatusCode >= 300:
		return failure[T](Error, "HTTP source rejected the request")
	}
	if response.ContentLength > maxResponseBytes {
		return failure[T](Error, "HTTP source response exceeds size limit")
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return failure[T](Unavailable, "HTTP source response could not be read")
	}
	if len(body) > maxResponseBytes {
		return failure[T](Error, "HTTP source response exceeds size limit")
	}
	var decoded *T
	if err := json.Unmarshal(body, &decoded); err != nil {
		return failure[T](Error, "HTTP source returned invalid JSON")
	}
	if decoded == nil {
		return failure[T](Unavailable, "HTTP source returned no data")
	}
	return available(*decoded)
}

func propagate[T, U any](result Result[T]) Result[U] {
	return Result[U]{State: result.State, Err: result.Err}
}
