/*
Copyright 2026 Ricardo Pinto.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package notify builds CompositionRollout webhook events and posts them once.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	rolloutsv1alpha1 "github.com/kanzifucius/xr-rollout-controller/api/v1alpha1"
)

const (
	// Timeout is how long one POST may take. A timeout is a miss and is not retried.
	Timeout = 10 * time.Second

	tokenKey    = "token"
	usernameKey = "username"
	passwordKey = "password"
	userAgent   = "xr-rollout-controller"
)

// Delivery is one event the controller that owns status should POST.
type Delivery struct {
	Stage           rolloutsv1alpha1.NotificationStage
	Composition     string
	PreviousPhase   rolloutsv1alpha1.RolloutPhase
	Phase           rolloutsv1alpha1.RolloutPhase
	PauseReason     *rolloutsv1alpha1.PauseReason
	TargetRevision  rolloutsv1alpha1.RevisionInfo
	CanarySelected  int32
	CanaryHealthy   int32
	CanaryUnhealthy int32
	WaveCurrent     int32
	WaveTotal       int32
	// ChangeNumber is the ticket for this cycle. Empty means no ticket.
	ChangeNumber string
	// Metadata is the string map for this cycle. Empty when the Start set none.
	Metadata map[string]string
	// Trigger is set only for an acknowledged-trigger event.
	Trigger *rolloutsv1alpha1.AcknowledgedTrigger
}

// Wants reports whether a stage filter matches one event.
// An empty list matches every phase change and skips wave progress and triggers.
func Wants(stages []rolloutsv1alpha1.NotificationStage, stage rolloutsv1alpha1.NotificationStage) bool {
	if len(stages) == 0 {
		return isPhaseStage(stage)
	}
	for _, candidate := range stages {
		if candidate == stage {
			return true
		}
	}
	return false
}

func isPhaseStage(stage rolloutsv1alpha1.NotificationStage) bool {
	switch stage {
	case rolloutsv1alpha1.NotificationStageIdle,
		rolloutsv1alpha1.NotificationStageCanarying,
		rolloutsv1alpha1.NotificationStageSoaking,
		rolloutsv1alpha1.NotificationStageAwaitingApproval,
		rolloutsv1alpha1.NotificationStagePromoting,
		rolloutsv1alpha1.NotificationStagePaused,
		rolloutsv1alpha1.NotificationStageCompleted,
		rolloutsv1alpha1.NotificationStageAborted:
		return true
	case rolloutsv1alpha1.NotificationStageWave,
		rolloutsv1alpha1.NotificationStageTrigger:
		return false
	default:
		return impossibleNotificationStage(stage)
	}
}

type neverStage struct{}

func impossibleNotificationStage(stage rolloutsv1alpha1.NotificationStage) bool {
	switch stage {
	case rolloutsv1alpha1.NotificationStageIdle,
		rolloutsv1alpha1.NotificationStageCanarying,
		rolloutsv1alpha1.NotificationStageSoaking,
		rolloutsv1alpha1.NotificationStageAwaitingApproval,
		rolloutsv1alpha1.NotificationStagePromoting,
		rolloutsv1alpha1.NotificationStagePaused,
		rolloutsv1alpha1.NotificationStageCompleted,
		rolloutsv1alpha1.NotificationStageAborted,
		rolloutsv1alpha1.NotificationStageWave,
		rolloutsv1alpha1.NotificationStageTrigger:
		return false
	default:
		var n neverStage
		_ = n
		return false
	}
}

// Deliveries returns the events that appeared between two per-composition snapshots.
// Phase changes come first, then wave progress, then newly acknowledged triggers.
func Deliveries(before, after []rolloutsv1alpha1.CompositionRolloutState) []Delivery {
	prev := indexStates(before)
	var out []Delivery
	for i := range after {
		out = append(out, deliveriesFor(prev[after[i].Composition], after[i])...)
	}
	return out
}

func indexStates(states []rolloutsv1alpha1.CompositionRolloutState) map[string]rolloutsv1alpha1.CompositionRolloutState {
	out := make(map[string]rolloutsv1alpha1.CompositionRolloutState, len(states))
	for i := range states {
		out[states[i].Composition] = states[i]
	}
	return out
}

func deliveriesFor(prev, next rolloutsv1alpha1.CompositionRolloutState) []Delivery {
	base := Delivery{
		Composition:     next.Composition,
		PreviousPhase:   prev.Phase,
		Phase:           next.Phase,
		PauseReason:     copyPause(next.PauseReason),
		TargetRevision:  next.TargetRevision,
		CanarySelected:  int32(len(next.CanarySelected())),
		CanaryHealthy:   canaryHealthy(next),
		CanaryUnhealthy: canaryUnhealthy(next),
		WaveCurrent:     waveCurrent(next),
		WaveTotal:       waveTotal(next),
		ChangeNumber:    next.ChangeNumber,
		Metadata:        copyMetadata(next.Metadata),
	}
	out := make([]Delivery, 0, 2+len(next.AcknowledgedTriggers))
	if next.Phase != "" && next.Phase != prev.Phase {
		phase := base
		phase.Stage = rolloutsv1alpha1.NotificationStage(next.Phase)
		out = append(out, phase)
	}
	if waveCurrent(next) > waveCurrent(prev) {
		wave := base
		wave.Stage = rolloutsv1alpha1.NotificationStageWave
		out = append(out, wave)
	}
	for _, ack := range newAcks(prev.AcknowledgedTriggers, next.AcknowledgedTriggers) {
		trig := base
		trig.Stage = rolloutsv1alpha1.NotificationStageTrigger
		copied := ack
		trig.Trigger = &copied
		out = append(out, trig)
	}
	return out
}

func copyMetadata(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func copyPause(in *rolloutsv1alpha1.PauseReason) *rolloutsv1alpha1.PauseReason {
	if in == nil {
		return nil
	}
	copied := *in
	return &copied
}

func newAcks(prev, next []rolloutsv1alpha1.AcknowledgedTrigger) []rolloutsv1alpha1.AcknowledgedTrigger {
	counts := make(map[string]int, len(prev))
	for i := range prev {
		counts[ackKey(prev[i])]++
	}
	out := make([]rolloutsv1alpha1.AcknowledgedTrigger, 0, len(next))
	for i := range next {
		key := ackKey(next[i])
		if counts[key] > 0 {
			counts[key]--
			continue
		}
		out = append(out, next[i])
	}
	return out
}

func ackKey(ack rolloutsv1alpha1.AcknowledgedTrigger) string {
	ts := ""
	if ack.AcknowledgedAt != nil && !ack.AcknowledgedAt.IsZero() {
		ts = ack.AcknowledgedAt.UTC().Format(time.RFC3339Nano)
	}
	return strings.Join([]string{
		string(ack.Action),
		ack.Revision,
		ack.Actor,
		ack.Outcome,
		ts,
	}, "\x00")
}

type wirePayload struct {
	Rollout        string                             `json:"rollout"`
	Composition    string                             `json:"composition"`
	TargetRevision wireRevision                       `json:"targetRevision"`
	PreviousPhase  rolloutsv1alpha1.RolloutPhase      `json:"previousPhase"`
	Phase          rolloutsv1alpha1.RolloutPhase      `json:"phase"`
	PauseReason    *wirePause                         `json:"pauseReason,omitempty"`
	Cluster        string                             `json:"cluster"`
	Environment    string                             `json:"environment"`
	ChangeNumber   string                             `json:"changeNumber,omitempty"`
	Metadata       map[string]string                  `json:"metadata,omitempty"`
	Canary         wireCanary                         `json:"canary"`
	Wave           wireWave                           `json:"wave"`
	Trigger        *wireTrigger                       `json:"trigger,omitempty"`
	Stage          rolloutsv1alpha1.NotificationStage `json:"stage"`
}

type wireRevision struct {
	Name     string `json:"name"`
	Revision int64  `json:"revision"`
}

type wirePause struct {
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

type wireCanary struct {
	Selected  int32 `json:"selected"`
	Healthy   int32 `json:"healthy"`
	Unhealthy int32 `json:"unhealthy"`
}

type wireWave struct {
	Current int32 `json:"current"`
	Total   int32 `json:"total"`
}

type wireTrigger struct {
	Action   rolloutsv1alpha1.TriggerAction `json:"action"`
	Revision string                         `json:"revision"`
	Actor    string                         `json:"actor"`
	Outcome  string                         `json:"outcome"`
}

// Payload is the JSON body for one event.
func Payload(rollout, cluster, environment string, d Delivery) ([]byte, error) {
	body := wirePayload{
		Rollout:     rollout,
		Composition: d.Composition,
		TargetRevision: wireRevision{
			Name:     d.TargetRevision.Name,
			Revision: d.TargetRevision.Revision,
		},
		PreviousPhase: d.PreviousPhase,
		Phase:         d.Phase,
		Cluster:       cluster,
		Environment:   environment,
		ChangeNumber:  d.ChangeNumber,
		Metadata:      copyMetadata(d.Metadata),
		Canary: wireCanary{
			Selected:  d.CanarySelected,
			Healthy:   d.CanaryHealthy,
			Unhealthy: d.CanaryUnhealthy,
		},
		Wave: wireWave{
			Current: d.WaveCurrent,
			Total:   d.WaveTotal,
		},
		Stage: d.Stage,
	}
	if d.PauseReason != nil {
		body.PauseReason = &wirePause{Reason: d.PauseReason.Reason, Message: d.PauseReason.Message}
	}
	if d.Trigger != nil {
		body.Trigger = &wireTrigger{
			Action:   d.Trigger.Action,
			Revision: d.Trigger.Revision,
			Actor:    d.Trigger.Actor,
			Outcome:  d.Trigger.Outcome,
		}
	}
	out, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("encode notification: %w", err)
	}
	return out, nil
}

// NewClient returns the HTTP client used for notification POSTs.
// Redirects are not followed. The deadline is Timeout. TLS uses the
// system roots; there is no client certificate.
func NewClient() *http.Client {
	return &http.Client{
		Timeout: Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// Post sends one JSON POST. It does not retry.
// A non-2xx status, a redirect, a timeout, or a bad credential is an error.
func Post(ctx context.Context, httpClient *http.Client, endpoint string, body []byte, kind rolloutsv1alpha1.NotificationAuthType, secret *corev1.Secret) error {
	if httpClient == nil {
		httpClient = NewClient()
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return fmt.Errorf("notification url is not http or https")
	}
	if parsed.User != nil {
		return fmt.Errorf("notification url must not contain user info")
	}

	ctx, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build notification request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)
	if err := applyAuth(req, kind, secret); err != nil {
		return err
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		if isTimeout(err) {
			return fmt.Errorf("notification timed out")
		}
		return fmt.Errorf("notification post: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("notification status %d", resp.StatusCode)
	}
	return nil
}

func applyAuth(req *http.Request, kind rolloutsv1alpha1.NotificationAuthType, secret *corev1.Secret) error {
	switch kind {
	case "", rolloutsv1alpha1.NotificationAuthNone:
		return nil
	case rolloutsv1alpha1.NotificationAuthBearer:
		token, err := secretString(secret, tokenKey)
		if err != nil {
			return err
		}
		if strings.ContainsAny(token, "\r\n") {
			return fmt.Errorf("notification secret key %q contains a line break", tokenKey)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return nil
	case rolloutsv1alpha1.NotificationAuthHeader:
		return applyHeaderMap(req, secret)
	case rolloutsv1alpha1.NotificationAuthBasic:
		user, err := secretString(secret, usernameKey)
		if err != nil {
			return err
		}
		pass, err := secretBytes(secret, passwordKey)
		if err != nil {
			return err
		}
		if strings.ContainsAny(user, "\r\n") || strings.ContainsAny(string(pass), "\r\n") {
			return fmt.Errorf("notification secret basic auth contains a line break")
		}
		req.SetBasicAuth(user, string(pass))
		return nil
	default:
		return impossibleAuth(kind)
	}
}

func applyHeaderMap(req *http.Request, secret *corev1.Secret) error {
	if secret == nil || len(secret.Data) == 0 {
		return fmt.Errorf("notification secret has no headers")
	}
	keys := make([]string, 0, len(secret.Data))
	for key := range secret.Data {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if !validHeaderName(key) {
			return fmt.Errorf("notification secret header name %q is invalid", key)
		}
		value := string(secret.Data[key])
		if strings.ContainsAny(value, "\r\n") {
			return fmt.Errorf("notification secret header %q contains a line break", key)
		}
		req.Header.Set(key, value)
	}
	return nil
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		if r <= ' ' || r >= 127 || r == ':' {
			return false
		}
	}
	return true
}

func secretString(secret *corev1.Secret, key string) (string, error) {
	raw, err := secretBytes(secret, key)
	if err != nil {
		return "", err
	}
	if len(raw) == 0 {
		return "", fmt.Errorf("notification secret key %q is missing", key)
	}
	return string(raw), nil
}

func secretBytes(secret *corev1.Secret, key string) ([]byte, error) {
	if secret == nil {
		return nil, fmt.Errorf("notification secret key %q is missing", key)
	}
	raw, ok := secret.Data[key]
	if !ok {
		return nil, fmt.Errorf("notification secret key %q is missing", key)
	}
	return raw, nil
}

func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// UnknownAuthError returns an error for an unrecognised NotificationAuthType.
func UnknownAuthError(kind rolloutsv1alpha1.NotificationAuthType) error {
	return impossibleAuth(kind)
}

type neverAuth struct{}

func impossibleAuth(kind rolloutsv1alpha1.NotificationAuthType) error {
	switch kind {
	case rolloutsv1alpha1.NotificationAuthNone,
		rolloutsv1alpha1.NotificationAuthBearer,
		rolloutsv1alpha1.NotificationAuthHeader,
		rolloutsv1alpha1.NotificationAuthBasic:
		return nil
	default:
		var n neverAuth
		_ = n
		return fmt.Errorf("notification auth %q is unknown", kind)
	}
}

func canaryHealthy(st rolloutsv1alpha1.CompositionRolloutState) int32 {
	if st.Canary == nil {
		return 0
	}
	return st.Canary.Healthy
}

func canaryUnhealthy(st rolloutsv1alpha1.CompositionRolloutState) int32 {
	if st.Canary == nil {
		return 0
	}
	return st.Canary.Unhealthy
}

func waveCurrent(st rolloutsv1alpha1.CompositionRolloutState) int32 {
	if st.Wave == nil {
		return 0
	}
	return st.Wave.Current
}

func waveTotal(st rolloutsv1alpha1.CompositionRolloutState) int32 {
	if st.Wave == nil {
		return 0
	}
	return st.Wave.Total
}
