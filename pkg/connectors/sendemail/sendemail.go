package sendemail

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/mail"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/connectors/docref"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/connectors/sendintent"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/connectors/shared"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/registry"
)

type ProviderClient interface {
	Send(ctx context.Context, msg EmailMessage) (messageID string, err error)
}

// AttachmentLimiter is implemented by a provider client whose API accepts
// less attachment data than shared.MaxAttachmentBytes. The core enforces the
// smaller limit on the total raw (decoded) attachment bytes before sending;
// a larger message is a permanent validation failure, not delivered.
type AttachmentLimiter interface {
	MaxAttachmentBytes() int64
}

type ProviderConstructor func(ctx context.Context, params map[string]any) (ProviderClient, error)

type EmailMessage struct {
	SenderName    string
	SenderEmail   string
	ReceiverName  string
	ReceiverEmail string
	Subject       string
	ContentType   string
	Body          string
	TemplateID    string
	Attachments   []EmailAttachment
}

type EmailAttachment struct {
	Filename    string
	ContentType string
	Content     []byte
}

var emailCredentialFieldNames = []string{
	"apiKey",
	"accessKey", "secretKey", "region",
	"tenantId", "clientId", "clientSecret",
	"serviceAccountKey",
}

var templatelessEmailProviders = map[string]bool{
	"microsoft-365":    true,
	"google-workspace": true,
}

const clientCacheLimit = 256

type Connector struct {
	providers map[string]ProviderConstructor
	docRefs   *docref.Service // document-reference resolution (nil: attachments disabled)
	intents   sendintent.Store

	clients *shared.ClientCache[ProviderClient]

	// now and preSendBudget bound the stage between a reservation and the
	// provider call (preSendDeadline); tests shorten them.
	now           func() time.Time
	preSendBudget time.Duration
}

// Option configures a Connector.
type Option func(*Connector)

// WithSendIntents enables duplicate-request protection for calls that carry a
// messageKey (package sendintent). It is not idempotency: see the delivery
// semantics in outcome.go.
func WithSendIntents(store sendintent.Store) Option {
	return func(c *Connector) { c.intents = store }
}

func New(providers map[string]ProviderConstructor, docRefs *docref.Service, opts ...Option) *Connector {
	c := &Connector{
		providers: providers,
		docRefs:   docRefs,
		clients:   shared.NewClientCache[ProviderClient](clientCacheLimit),

		now:           time.Now,
		preSendBudget: preSendBudget,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

func (*Connector) Type() string { return registry.TypeSendEmail }

func (s *Connector) Execute(ctx context.Context, input map[string]any) (map[string]any, error) {
	senderEmail := shared.StringField(input, "senderEmail")
	receiverEmail := shared.StringField(input, "receiverEmail")
	if senderEmail == "" || receiverEmail == "" {
		return s.finish(ctx, nil, "", fmt.Errorf("%w: senderEmail and receiverEmail are required", shared.ErrValidation))
	}
	if err := validateAddress("senderEmail", senderEmail); err != nil {
		return s.finish(ctx, nil, "", err)
	}
	if err := validateAddress("receiverEmail", receiverEmail); err != nil {
		return s.finish(ctx, nil, "", err)
	}

	provider := shared.StringField(input, "provider")
	ctor, err := s.constructorFor(provider)
	if err != nil {
		return s.finish(ctx, nil, "", err)
	}
	templateID := shared.StringField(input, "templateId")
	body := shared.StringField(input, "body")
	if templateID == "" && body == "" {
		return s.finish(ctx, nil, "", fmt.Errorf("%w: either templateId or body is required", shared.ErrValidation))
	}
	if templatelessEmailProviders[provider] && body == "" {
		return s.finish(ctx, nil, "", fmt.Errorf("%w: body is required for provider %q (no server-side template mechanism)", shared.ErrValidation, provider))
	}

	if err := validateBodyContentType(shared.StringField(input, "contentType")); err != nil {
		return s.finish(ctx, nil, "", err)
	}
	if err := validateSize(body, shared.StringField(input, "subject")); err != nil {
		return s.finish(ctx, nil, "", err)
	}

	// Optional duplicate-request protection: reserve the caller's messageKey
	// before anything else is done for the send. A redelivered job for an
	// intent already accepted is reported as the duplicate it is even when
	// its attachments have since expired, and nothing is downloaded again.
	intent, duplicate, err := s.reserveIntent(ctx, input)
	if duplicate != nil {
		out, err := duplicateResult(*duplicate, shared.StringField(input, "messageKey"))
		if err == nil {
			out["recipients"] = []string{receiverEmail}
			// The attachments may have expired since the accepted send, so
			// their hashes are not known here.
			if len(shared.StringSliceField(input, "attachments")) == 0 {
				out["attachments"] = sentAttachments(nil)
			}
		}
		return out, err
	}
	if err != nil {
		return s.finish(ctx, nil, "", err)
	}

	// From here every failure is recorded on the intent (not_delivered for
	// a validation or document-ref failure: nothing was sent), a panic too.
	g := &guard{s: s, ctx: ctx, intent: intent, provider: provider}
	// prepCtx bounds the work done before the send while an intent is
	// reserved (see preSendBudget); without one it is the call's context.
	prepCtx, reservedAt := ctx, time.Time{}
	if intent != nil {
		defer g.recordPanic()
		reservedAt = s.now()
		var cancel context.CancelFunc
		prepCtx, cancel = context.WithDeadline(ctx, reservedAt.Add(s.preSendBudget))
		defer cancel()
	}

	attachments, err := s.resolveAttachments(prepCtx, shared.StringSliceField(input, "attachments"))
	if err != nil {
		return g.finish("", err)
	}

	handle, err := s.clientFor(prepCtx, provider, ctor, input)
	if err != nil {
		if !errors.Is(err, shared.ErrValidation) {
			// The client could not be built: nothing was sent.
			err = NotDelivered(provider, 0, err)
		}
		return g.finish("", err)
	}
	defer handle.Release()
	client := handle.Client()

	if err := checkProviderAttachmentLimit(provider, client, attachments); err != nil {
		return g.finish("", err)
	}

	msg := EmailMessage{
		SenderName:    shared.StringField(input, "senderName"),
		SenderEmail:   senderEmail,
		ReceiverName:  shared.StringField(input, "receiverName"),
		ReceiverEmail: receiverEmail,
		Subject:       shared.StringField(input, "subject"),
		ContentType:   shared.StringField(input, "contentType"),
		Body:          body,
		TemplateID:    templateID,
		Attachments:   attachments,
	}

	if err := ctx.Err(); err != nil {
		// Cancelled before the send started: nothing reached the provider.
		return g.finish("", NotDelivered(provider, 0, err))
	}
	if intent != nil {
		if elapsed := s.now().Sub(reservedAt); elapsed > s.preSendBudget {
			// Too late to send under this reservation: the intent could turn
			// stale while the send is still in flight, and an operator's
			// resend of a stale intent would then duplicate the email.
			// Nothing was sent: not delivered, and a retry re-reserves it.
			return g.finish("", NotDelivered(provider, 0, shared.Transient("pre-send budget exceeded",
				fmt.Errorf("%s passed between the reservation and the send, over the %s pre-send budget", elapsed.Round(time.Millisecond), s.preSendBudget))))
		}
	}
	g.sendStarted = true
	messageID, err := client.Send(ctx, msg)
	if err != nil {
		return g.finish("", classifySend(provider, err))
	}
	out, err := g.finish(messageID, nil)
	out["recipients"] = []string{receiverEmail}
	out["attachments"] = sentAttachments(attachments)
	return out, err
}

// sentAttachments names each file that left with the email and its SHA-256, so
// a later step can record what was sent without reading the files again.
func sentAttachments(attachments []EmailAttachment) []map[string]string {
	out := make([]map[string]string, len(attachments))
	for i, a := range attachments {
		sum := sha256.Sum256(a.Content)
		out[i] = map[string]string{"name": a.Filename, "sha256": hex.EncodeToString(sum[:])}
	}
	return out
}

// guard finishes a call that reserved an intent, and records its outcome if
// the call panics instead: a panic is a bug and is re-raised, never hidden,
// but the intent must not be left pending (it would refuse every retry
// with the same messageKey as a duplicate for StalePendingAfter).
type guard struct {
	s        *Connector
	ctx      context.Context
	intent   *sendintent.Intent
	provider string
	// sendStarted: the provider client was called, so it may have handed the
	// message over before panicking.
	sendStarted bool
	// finished: finish attempted to record the outcome; a panic after that
	// (in the store's Record, or later) is not recorded again. A panic in
	// finish before it still is.
	finished bool
}

func (g *guard) finish(messageID string, sendErr error) (map[string]any, error) {
	return g.s.finishTracked(g.ctx, g.intent, messageID, sendErr, &g.finished)
}

// recordPanic is deferred by Execute once an intent is reserved: a panic
// before the send (resolving attachments, building the client) sent nothing
// and records not_delivered; a panic in or after the provider call records
// unknown. The panic is then re-raised.
func (g *guard) recordPanic() {
	r := recover()
	if r == nil {
		return
	}
	if !g.finished {
		g.finished = true
		if g.sendStarted {
			_, _ = g.s.finish(g.ctx, g.intent, "", Unknown(g.provider, 0, fmt.Errorf("panicked once the send had started: %v", r)))
		} else {
			_, _ = g.s.finish(g.ctx, g.intent, "", NotDelivered(g.provider, 0, fmt.Errorf("panicked before the send: %v", r)))
		}
	}
	panic(r)
}

// preSendBudget bounds the time between reserving an intent and calling the
// provider. A reservation older than sendintent.StalePendingAfter may be
// taken over by an operator's explicit resend while it is still pending, so
// the send must start early enough to finish (shared.ProviderHTTPTimeout)
// and be recorded (recordTimeout) before then, with a minute to spare:
// 15 min − 2 min − 10 s − 1 min = 11 min 50 s. Resolving attachments and
// building the client run under this deadline; a call that still gets past
// it is not sent (not delivered, transient).
const preSendBudget = sendintent.StalePendingAfter - shared.ProviderHTTPTimeout - recordTimeout - time.Minute

// maxBodyBytes and maxSubjectBytes cap the body and subject, checked with the
// other input before anything is reserved. 5 MiB of body is more than any
// provider's inline request takes with room to spare (Microsoft Graph's
// whole sendMail request is 4 MB; Gmail's message 25 MB after
// quoted-printable encoding, which can triple non-ASCII text), and keeps a
// runaway template from being held in memory per call. 998 bytes is RFC
// 5322's line limit, a ceiling no real subject approaches.
const (
	maxBodyBytes    = 5 << 20
	maxSubjectBytes = 998
)

// validateSize enforces maxBodyBytes and maxSubjectBytes.
func validateSize(body, subject string) error {
	if len(body) > maxBodyBytes {
		return fmt.Errorf("%w: body must be at most %d bytes", shared.ErrValidation, maxBodyBytes)
	}
	if len(subject) > maxSubjectBytes {
		return fmt.Errorf("%w: subject must be at most %d bytes", shared.ErrValidation, maxSubjectBytes)
	}
	return nil
}

// bodyContentTypes is the registry's contentType enum; empty is text/plain.
var bodyContentTypes = map[string]bool{"": true, "text/plain": true, "text/html": true}

// validateBodyContentType enforces the registry's enum for the body's
// contentType: the value reaches a MIME header (Gmail) or selects the body
// kind (SES, Graph), so nothing else is passed on.
func validateBodyContentType(contentType string) error {
	if !bodyContentTypes[contentType] {
		return fmt.Errorf("%w: contentType must be text/plain or text/html", shared.ErrValidation)
	}
	return nil
}

// maxMessageKeyBytes bounds a messageKey, which is stored and indexed.
const maxMessageKeyBytes = 512

// validateMessageKey requires valid UTF-8 without control characters (NUL
// cannot be stored in a PostgreSQL text column) of at most 512 bytes.
func validateMessageKey(messageKey string) error {
	if len(messageKey) > maxMessageKeyBytes {
		return fmt.Errorf("%w: messageKey must be at most %d bytes", shared.ErrValidation, maxMessageKeyBytes)
	}
	if !utf8.ValidString(messageKey) || strings.IndexFunc(messageKey, unicode.IsControl) >= 0 {
		return fmt.Errorf("%w: messageKey must be valid UTF-8 without control characters", shared.ErrValidation)
	}
	return nil
}

// checkProviderAttachmentLimit enforces the provider's own attachment limit
// when it is below shared.MaxAttachmentBytes (already enforced by
// resolveAttachments).
func checkProviderAttachmentLimit(provider string, client ProviderClient, attachments []EmailAttachment) error {
	limiter, ok := client.(AttachmentLimiter)
	if !ok || limiter.MaxAttachmentBytes() <= 0 || limiter.MaxAttachmentBytes() >= shared.MaxAttachmentBytes {
		return nil
	}
	var total int64
	for _, a := range attachments {
		total += int64(len(a.Content))
	}
	if limit := limiter.MaxAttachmentBytes(); total > limit {
		return fmt.Errorf("%w: attachments total %d bytes, over provider %q's %d-byte limit", shared.ErrValidation, total, provider, limit)
	}
	return nil
}

// reserveIntent records a send intent when the call carries a messageKey and
// the connector has a store. A key already reserved is returned as duplicate
// (Execute reports it), unless the call is an explicit resend of the intent's
// current attempt (resend: true, resendAttempt: n).
func (s *Connector) reserveIntent(ctx context.Context, input map[string]any) (intent, duplicate *sendintent.Intent, err error) {
	messageKey := shared.StringField(input, "messageKey")
	if messageKey == "" {
		return nil, nil, nil
	}
	if err := validateMessageKey(messageKey); err != nil {
		return nil, nil, err
	}
	resendFrom, err := resendAttempt(input)
	if err != nil {
		return nil, nil, err
	}
	if s.intents == nil {
		return nil, nil, fmt.Errorf("%w: messageKey needs a send-intent store (sendemail.WithSendIntents / connectors.Config.SendIntents)", shared.ErrValidation)
	}
	tenant, ok := shared.TenantFromContext(ctx)
	if !ok {
		return nil, nil, shared.ErrMissingTenant
	}
	token := uuid.NewString()
	in, reserved, err := s.intents.Reserve(ctx, tenant, messageKey, resendFrom, token)
	if err != nil {
		if errors.Is(err, sendintent.ErrNotReserved) {
			// The store knows nothing was reserved: the failure keeps its
			// class (a transient one may be retried).
			return nil, nil, NotDelivered("send-intent store", 0, err)
		}
		// Ambiguous: the reservation may have committed and only the reply
		// been lost.
		if owned := s.recoverReservation(ctx, tenant, messageKey, token); owned != nil {
			return owned, nil, nil
		}
		// No intent of ours could be confirmed, so nothing is sent. Not
		// finding it is no proof that it did not commit: the commit may
		// become visible later (a synchronous standby confirming it), and a
		// reservation left pending would refuse every retry as a duplicate.
		// Only a release that changed this call's pending reservation to
		// not_delivered settles it; then the failure keeps its class.
		// Otherwise it must not be retried automatically (class unknown):
		// verify, then resend.
		if s.releaseReservation(ctx, tenant, messageKey, token) {
			return nil, nil, NotDelivered("send-intent store", 0, err)
		}
		return nil, nil, &SendError{Outcome: OutcomeNotDelivered, Provider: "send-intent store", Err: err, IntentUnrecorded: true}
	}
	if !reserved {
		return nil, &in, nil
	}
	return &in, nil, nil
}

// recoverReservation handles an ambiguous Reserve failure: the statement
// may have committed. The intent is read back (detached from the call's
// cancellation, bounded); it is this call's reservation only when it
// carries this call's token and is still pending.
func (s *Connector) recoverReservation(ctx context.Context, tenant, messageKey, token string) *sendintent.Intent {
	getCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	in, found, err := s.intents.Get(getCtx, tenant, messageKey)
	if err != nil || !found || in.ReservationToken != token || in.Status != sendintent.StatusPending {
		return nil
	}
	return &in
}

// releaseReservation releases, best effort, a reservation of this call that
// may have committed unseen (sendintent.Releaser; detached from the call's
// cancellation, bounded). It reports whether the store released this call's
// pending reservation — the only proof that none is left pending.
func (s *Connector) releaseReservation(ctx context.Context, tenant, messageKey, token string) bool {
	releaser, ok := s.intents.(sendintent.Releaser)
	if !ok {
		return false
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	released, err := releaser.Release(releaseCtx, tenant, messageKey, token)
	return err == nil && released
}

// resendAttempt reads the explicit-resend inputs: resend: true must name the
// attempt it resends (resendAttempt, the intent's current attempts as shown
// with the duplicate), so a redelivered resend request cannot send a third
// time. 0 is no resend.
func resendAttempt(input map[string]any) (int, error) {
	attempt, present, err := intField(input, "resendAttempt")
	if err != nil {
		return 0, err
	}
	switch resend := shared.BoolField(input, "resend"); {
	case resend && attempt < 1:
		return 0, fmt.Errorf("%w: resend needs resendAttempt: the send intent's current attempts (shown with the duplicate)", shared.ErrValidation)
	case present && (attempt < 1 || attempt > math.MaxInt32):
		return 0, fmt.Errorf("%w: resendAttempt must be between 1 and %d", shared.ErrValidation, math.MaxInt32)
	case !resend && present:
		return 0, fmt.Errorf("%w: resendAttempt is only valid with resend: true", shared.ErrValidation)
	case resend:
		return int(attempt), nil
	default:
		return 0, nil
	}
}

// maxExactFloat is the largest magnitude below which every integer is exact
// in a float64.
const maxExactFloat = 1 << 53

// intField reads an optional integer input, as a Go integer or a JSON number
// with no fraction.
func intField(input map[string]any, key string) (value int64, present bool, err error) {
	raw, ok := input[key]
	if !ok || raw == nil {
		return 0, false, nil
	}
	switch v := raw.(type) {
	case int:
		return int64(v), true, nil
	case int64:
		return v, true, nil
	case float64:
		if v == math.Trunc(v) && math.Abs(v) <= maxExactFloat {
			return int64(v), true, nil
		}
	case json.Number:
		if n, convErr := v.Int64(); convErr == nil {
			return n, true, nil
		}
	}
	return 0, true, fmt.Errorf("%w: %s must be an integer", shared.ErrValidation, key)
}

// duplicateResult reports a request whose messageKey already has an intent
// that was not re-reserved. Nothing was sent by this request. A duplicate of
// an accepted intent succeeds (the email was sent: a redelivered job after a
// crash before its acknowledgement is then idempotent); any other is a
// *sendintent.DuplicateRequestError. Both carry the intent's state.
func duplicateResult(in sendintent.Intent, messageKey string) (map[string]any, error) {
	out := map[string]any{
		"sent":            false,
		"duplicate":       true,
		"sendIntentId":    in.ID,
		"status":          string(in.Status),
		"attempts":        in.Attempts,
		"deliveryOutcome": string(intentOutcome(in.Status)),
	}
	if in.Status == sendintent.StatusAccepted {
		// The fields a successful send returns, from the accepted attempt,
		// so later steps read the same output; sent stays false (nothing was
		// sent by this request) and duplicate true.
		out["providerMessageId"] = in.ProviderMessageID
		out["messageId"] = in.ProviderMessageID
		out["sentAt"] = in.UpdatedAt.UTC()
		return out, nil
	}
	return out, &sendintent.DuplicateRequestError{IntentID: in.ID, MessageKey: messageKey, Status: in.Status, Attempts: in.Attempts}
}

// intentOutcome is the delivery outcome an intent's status reports; a
// pending intent (in flight, or its worker stopped mid-send) is unknown.
func intentOutcome(status sendintent.Status) Outcome {
	switch status {
	case sendintent.StatusAccepted:
		return OutcomeAccepted
	case sendintent.StatusNotDelivered:
		return OutcomeNotDelivered
	default:
		return OutcomeUnknown
	}
}

// recordTimeout bounds storing a send's outcome on its intent, and reading
// back an intent whose reservation reply was lost.
const recordTimeout = 10 * time.Second

// finish builds the output, records the outcome on the intent, and returns
// sendErr. Every result carries deliveryOutcome; an error that is not a
// delivery outcome (invalid input, missing call context) means nothing was
// sent: not_delivered. A failed send still returns the output map, so the
// caller can record the delivery outcome with the failure. Recording the
// intent never turns a successful send into an error: a false failure invites
// a resend, which would duplicate the email.
func (s *Connector) finish(ctx context.Context, intent *sendintent.Intent, messageID string, sendErr error) (map[string]any, error) {
	return s.finishTracked(ctx, intent, messageID, sendErr, nil)
}

// finishTracked is finish; it sets *attempted (when not nil) just before the
// outcome is handed to the store, so a panic before that point is still
// recorded by the guard.
func (s *Connector) finishTracked(ctx context.Context, intent *sendintent.Intent, messageID string, sendErr error, attempted *bool) (map[string]any, error) {
	out := intentOutput(intent, map[string]any{"sent": sendErr == nil})
	outcome := OutcomeOf(sendErr)
	if outcome == "" {
		outcome = OutcomeNotDelivered
	}
	out["deliveryOutcome"] = string(outcome)
	// A provider message ID can hold anything (NUL, invalid UTF-8): the
	// worker stores the output as jsonb, which refuses \u0000. It is made
	// storable once, so the output and the intent carry the same value (a
	// duplicate of an accepted intent returns the recorded one).
	messageID = recordable(messageID)
	if sendErr == nil {
		out["messageId"] = messageID
		out["sentAt"] = time.Now().UTC()
	}

	if intent != nil && s.intents != nil {
		status := sendintent.Status(outcome)
		// Provider error text can hold anything (a response cut mid-rune,
		// a NUL): PostgreSQL text refuses both, and a refused write would
		// leave the intent pending.
		detail := recordable(errorDetail(sendErr))
		// Detached from the call's cancellation (the outcome must be kept even
		// if the caller gave up) but bounded: a stuck database must not hold
		// the call after the provider already accepted the message.
		recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		if attempted != nil {
			*attempted = true
		}
		err := s.intents.Record(recordCtx, intent.ID, intent.Attempts, status, messageID, detail)
		cancel()
		if err != nil {
			out["sendIntentWarning"] = fmt.Sprintf("outcome not recorded on send intent: %v", err)
			// The intent stays pending: a retry with this messageKey would be
			// refused as a duplicate, so the failure must not invite one.
			var sendError *SendError
			switch {
			case errors.As(sendErr, &sendError):
				unrecorded := *sendError
				unrecorded.IntentUnrecorded = true
				sendErr = &unrecorded
			case sendErr != nil:
				// A failure that is no delivery outcome (invalid input found
				// after the reservation, a missing tenant): nothing was sent,
				// but the intent is still pending, so it gets the same
				// unknown class as any other unrecorded outcome. The cause
				// stays in Err (its ErrValidation class is hidden: a
				// permanent class would tell the caller nothing more is to be
				// done, while the pending intent needs resolving).
				sendErr = &SendError{Outcome: OutcomeNotDelivered, Provider: "send-intent store", Err: sendErr, IntentUnrecorded: true}
			}
		}
	}
	return out, sendErr
}

// errorDetail is err's text for the intent's detail. Error() is the error
// type's own code (an adapter's, a mock's): a panic in it must not stop the
// outcome from being recorded, so it is recovered and a fallback is used.
func errorDetail(err error) (detail string) {
	if err == nil {
		return ""
	}
	defer func() {
		if r := recover(); r != nil {
			detail = fmt.Sprintf("error text unavailable (%T.Error panicked: %v)", err, r)
		}
	}()
	return err.Error()
}

// maxRecordedBytes caps the text recorded on a send intent.
const maxRecordedBytes = 4 << 10

// recordable makes s storable as PostgreSQL text: valid UTF-8, no NUL, at
// most maxRecordedBytes (cut on a rune boundary).
func recordable(s string) string {
	s = strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
	if len(s) <= maxRecordedBytes {
		return s
	}
	cut := maxRecordedBytes
	for !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func intentOutput(intent *sendintent.Intent, out map[string]any) map[string]any {
	if intent != nil {
		out["sendIntentId"] = intent.ID
	}
	return out
}

// constructorFor returns the configured constructor for provider. Execute
// calls it with the other input checks, before any intent is reserved, so a
// missing or unconfigured provider never creates a send intent.
func (s *Connector) constructorFor(provider string) (ProviderConstructor, error) {
	if provider == "" {
		return nil, fmt.Errorf("%w: provider is required", shared.ErrValidation)
	}
	ctor, ok := s.providers[provider]
	if !ok {
		return nil, fmt.Errorf("%w: provider %q is not configured", shared.ErrValidation, provider)
	}
	return ctor, nil
}

// clientFor returns a handle on the provider client for this call's
// credentials and sender. The caller must Release it when the call is
// finished; a reset of the cache never closes a client while a handle is out.
func (s *Connector) clientFor(ctx context.Context, provider string, ctor ProviderConstructor, input map[string]any) (*shared.ClientHandle[ProviderClient], error) {
	return s.clients.Acquire(emailCacheKey(provider, input), func() (ProviderClient, error) {
		client, err := ctor(ctx, input)
		if err != nil {
			// Not shared.Classify: a send-email failure must never carry the
			// retryable ErrUpstream class. Execute reports it as ErrNotDelivered.
			return nil, fmt.Errorf("build %s client: %w", provider, err)
		}
		return client, nil
	})
}

// ResetClients retires every cached provider client, for example after
// credentials are rotated. Clients in use by an in-flight call are closed
// when that call finishes; new calls build fresh clients.
func (s *Connector) ResetClients() { s.clients.Reset() }

func emailCacheKey(provider string, input map[string]any) string {
	h := sha256.New()
	h.Write([]byte(provider))
	h.Write([]byte{0})
	h.Write([]byte(shared.StringField(input, "senderEmail")))
	names := append([]string(nil), emailCredentialFieldNames...)
	sort.Strings(names)
	for _, name := range names {
		h.Write([]byte{0})
		h.Write([]byte(shared.StringField(input, name)))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Connector) resolveAttachments(ctx context.Context, refs []string) ([]EmailAttachment, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if s.docRefs == nil {
		return nil, fmt.Errorf("%w: attachments need a document-ref service (connectors.Config.DocRefs)", shared.ErrValidation)
	}
	tenant, ok := shared.TenantFromContext(ctx)
	if !ok {
		return nil, shared.ErrMissingTenant
	}
	out := make([]EmailAttachment, 0, len(refs))
	var total int64
	for i, ref := range refs {
		// Fetched from S3 and verified (size, SHA-256) in full before
		// anything is sent; never larger than the remaining attachment budget.
		stored, content, err := s.docRefs.Read(ctx, tenant, ref, shared.MaxAttachmentBytes-total)
		if errors.Is(err, docref.ErrTooLarge) {
			return nil, fmt.Errorf("%w: attachments exceed the %d-byte total limit: %w", shared.ErrValidation, shared.MaxAttachmentBytes, err)
		}
		if docref.IsResolutionFailure(err) {
			return nil, fmt.Errorf("%w: attachments[%d]: %w", shared.ErrValidation, i, err)
		}
		if err != nil {
			// Valkey or S3 unavailable: resolved before anything is sent, so a
			// retry cannot duplicate the email. A store that reports itself
			// temporarily unavailable (full, resharding, AOF not confirmed)
			// is transient; network failures are classified by their cause.
			if errors.Is(err, docref.ErrUnavailable) {
				err = shared.Transient("document-ref store unavailable", err)
			}
			return nil, NotDelivered("document-ref store", 0, err)
		}
		contentType := stored.ContentType
		total += int64(len(content))
		// Read is given the remaining budget, so this cannot trigger today; it
		// stays as the limit's own guard rather than relying on docref's.
		if total > shared.MaxAttachmentBytes {
			return nil, fmt.Errorf("%w: attachments exceed the %d-byte total limit", shared.ErrValidation, shared.MaxAttachmentBytes)
		}
		out = append(out, EmailAttachment{
			Filename:    attachmentFilename(i, contentType),
			ContentType: contentType,
			Content:     content,
		})
	}
	return out, nil
}

var attachmentExtensions = map[string]string{
	"application/pdf": ".pdf",
	"image/png":       ".png",
	"image/jpeg":      ".jpg",
	"text/plain":      ".txt",
	"text/csv":        ".csv",
}

func attachmentFilename(index int, contentType string) string {
	return fmt.Sprintf("attachment-%d%s", index+1, attachmentExtensions[contentType])
}

// validateAddress requires exactly one bare address. A value such as
// "a@x.com, b@y.com" would otherwise add recipients on a provider that takes a
// raw To header (Gmail), and "Name <a@x.com>" belongs in the name fields.
func validateAddress(field, value string) error {
	addr, err := mail.ParseAddress(value)
	if err != nil || addr.Name != "" || addr.Address != value {
		return fmt.Errorf("%w: %s must be a single email address", shared.ErrValidation, field)
	}
	return nil
}
