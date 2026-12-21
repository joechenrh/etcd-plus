package backup

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type s3Store struct{ endpoint, region, bucket, access, secret string }

func S3Store(endpoint, region, bucket, accessKey, secretKey string) Store {
	endpoint = strings.TrimRight(endpoint, "/")
	if !strings.Contains(endpoint, "://") {
		endpoint = "http://" + endpoint
	}
	return &s3Store{endpoint, region, bucket, accessKey, secretKey}
}

func mac(key []byte, value string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(value))
	return h.Sum(nil)
}

func (s *s3Store) sign(req *http.Request, data []byte, now time.Time) {
	stamp := now.UTC().Format("20060102T150405Z")
	day := stamp[:8]
	hash := digest(data)
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", hash)
	const names = "host;x-amz-content-sha256;x-amz-date"
	headers := "host:" + req.URL.Host + "\nx-amz-content-sha256:" + hash + "\nx-amz-date:" + stamp + "\n"
	canonical := strings.Join([]string{req.Method, req.URL.EscapedPath(), "", headers, names, hash}, "\n")
	scope := day + "/" + s.region + "/s3/aws4_request"
	input := "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + digest([]byte(canonical))
	key := mac([]byte("AWS4"+s.secret), day)
	key = mac(mac(mac(key, s.region), "s3"), "aws4_request")
	const format = "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%x"
	req.Header.Set("Authorization", fmt.Sprintf(format, s.access, scope, names, mac(key, input)))
}

func (s *s3Store) request(ctx context.Context, method, key string, data []byte) ([]byte, int, error) {
	addr := s.endpoint + "/" + s.bucket
	if key != "" {
		if !fs.ValidPath(key) {
			return nil, 0, fs.ErrInvalid
		}
		escaped := strings.ReplaceAll(url.QueryEscape(key), "+", "%20")
		addr += "/" + strings.ReplaceAll(escaped, "%2F", "/")
	}
	req, err := http.NewRequestWithContext(ctx, method, addr, bytes.NewReader(data))
	if err != nil {
		return nil, 0, err
	}
	s.sign(req, data, time.Now())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return nil, resp.StatusCode, fmt.Errorf("%s %s: %s %s", method, addr, resp.Status, msg)
	}
	buf, err := io.ReadAll(resp.Body)
	return buf, resp.StatusCode, err
}

func (s *s3Store) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := s.request(ctx, http.MethodGet, key, nil)
	return data, err
}

func (s *s3Store) Put(ctx context.Context, key string, data []byte) error {
	_, code, err := s.request(ctx, http.MethodPut, key, data)
	if code != http.StatusNotFound {
		return err
	}
	var body []byte
	if s.region != "us-east-1" {
		body = []byte(`<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>` + s.region + `</LocationConstraint></CreateBucketConfiguration>`)
	}
	if _, _, err := s.request(ctx, http.MethodPut, "", body); err != nil {
		return err
	}
	_, _, err = s.request(ctx, http.MethodPut, key, data)
	return err
}
