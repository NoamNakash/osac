package aap

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("AAP HTTP congestion contracts", func() {
	const launchPath = "/v2/job_templates/42/launch/"

	newClient := func(handler http.HandlerFunc) *Client {
		server := httptest.NewServer(handler)
		client := NewClient(server.URL, "test-token", false)
		DeferCleanup(server.Close)
		DeferCleanup(client.httpClient.CloseIdleConnections)
		return client
	}

	It("returns a timeout when a launch response body stalls", func(ctx SpecContext) {
		flushed := make(chan struct{})
		client := newClient(func(w http.ResponseWriter, r *http.Request) {
			defer GinkgoRecover()
			Expect(r.Method).To(Equal(http.MethodPost))
			Expect(r.URL.Path).To(Equal(launchPath))
			w.WriteHeader(http.StatusCreated)
			Expect(http.NewResponseController(w).Flush()).To(Succeed())
			close(flushed)

			// Hold the response open until the caller stops waiting.
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		})
		client.httpClient.Timeout = time.Second

		launch, err := client.LaunchJobTemplate(ctx, LaunchJobTemplateRequest{TemplateID: 42})
		Expect(flushed).To(BeClosed())
		Expect(launch).To(BeNil())
		var timeout net.Error
		Expect(errors.As(err, &timeout)).To(BeTrue(), "expected a network timeout, got %v", err)
		Expect(timeout.Timeout()).To(BeTrue())
	}, SpecTimeout(5*time.Second))

	It("returns a transport error when the launch connection closes without a response", func(ctx SpecContext) {
		received := make(chan struct{})
		client := newClient(func(_ http.ResponseWriter, r *http.Request) {
			func() {
				defer GinkgoRecover()
				Expect(r.Method).To(Equal(http.MethodPost))
				Expect(r.URL.Path).To(Equal(launchPath))
				_, err := io.Copy(io.Discard, r.Body)
				Expect(err).NotTo(HaveOccurred())
				close(received)
			}()
			panic(http.ErrAbortHandler)
		})

		launch, err := client.LaunchJobTemplate(ctx, LaunchJobTemplateRequest{TemplateID: 42})
		Expect(received).To(BeClosed())
		Expect(launch).To(BeNil())
		Expect(err).To(MatchError(io.EOF))
	}, SpecTimeout(5*time.Second))

	DescribeTable("distinguishes congestion errors from successful empty discovery",
		func(ctx SpecContext, status int) {
			const label = "attempt+1 & retry"
			client := newClient(func(w http.ResponseWriter, r *http.Request) {
				defer GinkgoRecover()
				Expect(r.Method).To(Equal(http.MethodGet))
				Expect(r.URL.Path).To(Equal("/v2/jobs/"))
				Expect(r.URL.Query()["labels__name"]).To(Equal([]string{label}))
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{"next":null,"results":[]}`)
			})

			jobs, err := client.ListJobsByLabel(ctx, label)
			if status == http.StatusOK {
				Expect(err).NotTo(HaveOccurred())
				Expect(jobs).To(BeEmpty())
			} else {
				Expect(err).To(MatchError(ContainSubstring(fmt.Sprintf("status code %d", status))))
				Expect(jobs).To(BeNil())
			}
		},
		Entry("200 with no jobs", http.StatusOK, SpecTimeout(5*time.Second)),
		Entry("429 with an empty-list body", http.StatusTooManyRequests, SpecTimeout(5*time.Second)),
		Entry("503 with an empty-list body", http.StatusServiceUnavailable, SpecTimeout(5*time.Second)),
	)

	It("decodes an accepted launch even when the endpoint reports ignored labels", func(ctx SpecContext) {
		client := newClient(func(w http.ResponseWriter, r *http.Request) {
			defer GinkgoRecover()
			switch {
			case r.Method == http.MethodPost && r.URL.Path == launchPath:
				var body struct {
					Labels []int `json:"labels"`
				}
				Expect(json.NewDecoder(r.Body).Decode(&body)).To(Succeed())
				Expect(body.Labels).To(Equal([]int{11, 12}))
				w.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(w, `{"id":7,"ignored_fields":{"labels":[11,12]}}`)
			case r.Method == http.MethodGet && r.URL.Path == "/v2/jobs/":
				Expect(r.URL.Query().Get("labels__name")).To(Equal("attempt-1"))
				_, _ = io.WriteString(w, `{"next":null,"results":[]}`)
			default:
				http.NotFound(w, r)
			}
		})

		launch, err := client.LaunchJobTemplate(ctx, LaunchJobTemplateRequest{
			TemplateID: 42,
			Labels:     []int{11, 12},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(launch).To(Equal(&LaunchJobTemplateResponse{JobID: 7}))

		jobs, err := client.ListJobsByLabel(ctx, "attempt-1")
		Expect(err).NotTo(HaveOccurred())
		Expect(jobs).To(BeEmpty())
	}, SpecTimeout(5*time.Second))

	It("accepts cancellation acknowledgement while a separate job observation is running", func(ctx SpecContext) {
		client := newClient(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v2/jobs/7/cancel/":
				w.WriteHeader(http.StatusAccepted)
			case r.Method == http.MethodGet && r.URL.Path == "/v2/jobs/7/":
				_, _ = io.WriteString(w, `{"id":7,"status":"running"}`)
			default:
				http.NotFound(w, r)
			}
		})

		Expect(client.CancelJob(ctx, "7")).To(Succeed())
		job, err := client.GetJob(ctx, "7")
		Expect(err).NotTo(HaveOccurred())
		Expect(job.ID).To(Equal(7))
		Expect(job.Status).To(Equal("running"))
	}, SpecTimeout(5*time.Second))
})
