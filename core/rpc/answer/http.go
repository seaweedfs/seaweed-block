package answer

import (
	"io"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
)

// DoHTTP records transport evidence for one HTTP call. An already admitted
// operation must pass PossiblyAdmitted even when this call only polls it.
func DoHTTP(client *http.Client, req *http.Request, phase Phase) (*http.Response, error) {
	// Lack of trace support is not proof of an unsent request. GotConn is
	// conservative: from that point a request write may have started, even
	// if a WroteHeaders callback never arrives after a partial write.
	var traced, connected atomic.Bool
	trace := &httptrace.ClientTrace{
		GetConn: func(string) { traced.Store(true) },
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	resp, err := client.Do(req)
	observed := PossiblyAdmitted
	if phase == Unsent && traced.Load() && !connected.Load() {
		observed = Unsent
	}
	if err != nil {
		return resp, Record(observed, err)
	}
	if resp.Body != nil {
		resp.Body = &responseBody{ReadCloser: resp.Body}
	}
	return resp, nil
}

type responseBody struct{ io.ReadCloser }

func (body *responseBody) Read(p []byte) (int, error) {
	n, err := body.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		err = Record(PossiblyAdmitted, err)
	}
	return n, err
}
