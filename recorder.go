package idempotency

import "net/http"

// recorder captures a handler's response so it can be both cached and
// written to the real client in one pass.
type recorder struct {
	header     http.Header
	status     int
	body       []byte
	wroteState bool
}

func newRecorder() *recorder {
	return &recorder{header: make(http.Header)}
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(status int) {
	if r.wroteState {
		return
	}
	r.status = status
	r.wroteState = true
}

func (r *recorder) Write(b []byte) (int, error) {
	if !r.wroteState {
		r.WriteHeader(http.StatusOK)
	}
	r.body = append(r.body, b...)
	return len(b), nil
}

// writeTo replays a captured (or stored) response onto a real ResponseWriter.
func writeTo(w http.ResponseWriter, header http.Header, status int, body []byte) {
	dst := w.Header()
	for k, v := range header {
		dst[k] = append([]string(nil), v...)
	}
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	if len(body) > 0 {
		_, _ = w.Write(body)
	}
}
