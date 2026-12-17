package sendemail_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/connectors/docref"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/connectors/sendemail"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/connectors/sendintent"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/connectors/shared"
)

func mockSendEmailProviders(client *sendemail.MockSendEmailClient) map[string]sendemail.ProviderConstructor {
	return map[string]sendemail.ProviderConstructor{
		"sendgrid": func(context.Context, map[string]any) (sendemail.ProviderClient, error) {
			return client, nil
		},
	}
}

func TestSendEmail_HappyPath(t *testing.T) {
	t.Parallel()

	client := sendemail.NewMockSendEmailClient()
	conn := sendemail.New(mockSendEmailProviders(client), docref.NewMemoryService())

	out, err := conn.Execute(context.Background(), map[string]any{
		"provider":      "sendgrid",
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
		"subject":       "hi",
		"body":          "hello",
	})
	require.NoError(t, err)
	assert.Equal(t, true, out["sent"])
	assert.NotEmpty(t, out["messageId"])

	sent := client.Sent()
	require.Len(t, sent, 1)
	assert.Equal(t, "hello", sent[0].Body)

	client.Reset()
	assert.Empty(t, client.Sent())
}

func TestSendEmail_MissingProvider_IsValidationError(t *testing.T) {
	t.Parallel()

	conn := sendemail.New(mockSendEmailProviders(sendemail.NewMockSendEmailClient()), docref.NewMemoryService())

	_, err := conn.Execute(context.Background(), map[string]any{
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
		"body":          "hello",
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, shared.ErrValidation))
}

func TestSendEmail_UnconfiguredProvider_IsValidationError(t *testing.T) {
	t.Parallel()

	conn := sendemail.New(mockSendEmailProviders(sendemail.NewMockSendEmailClient()), docref.NewMemoryService())

	_, err := conn.Execute(context.Background(), map[string]any{
		"provider":      "aws-ses",
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
		"body":          "hello",
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, shared.ErrValidation))
}

func TestSendEmail_MissingBodyAndTemplate(t *testing.T) {
	t.Parallel()

	conn := sendemail.New(mockSendEmailProviders(sendemail.NewMockSendEmailClient()), docref.NewMemoryService())

	_, err := conn.Execute(context.Background(), map[string]any{
		"provider":      "sendgrid",
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, shared.ErrValidation))
}

func TestSendEmail_TemplatelessProviderRequiresBody_IsValidationError(t *testing.T) {
	t.Parallel()

	client := sendemail.NewMockSendEmailClient()
	providers := map[string]sendemail.ProviderConstructor{
		"microsoft-365": func(context.Context, map[string]any) (sendemail.ProviderClient, error) {
			return client, nil
		},
	}
	conn := sendemail.New(providers, docref.NewMemoryService())

	_, err := conn.Execute(context.Background(), map[string]any{
		"provider":      "microsoft-365",
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
		"templateId":    "welcome-template",
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, shared.ErrValidation))
}

func TestSendEmail_UnresolvableAttachment_IsValidationError(t *testing.T) {
	t.Parallel()

	conn := sendemail.New(mockSendEmailProviders(sendemail.NewMockSendEmailClient()), docref.NewMemoryService())

	_, err := conn.Execute(shared.WithTenant(context.Background(), "tenant-1"), map[string]any{
		"provider":      "sendgrid",
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
		"body":          "hello",
		"attachments":   []any{"docref:no-such-ref"},
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, shared.ErrValidation))
}

func TestSendEmail_ProviderError_Propagates(t *testing.T) {
	t.Parallel()

	client := sendemail.NewMockSendEmailClient()
	client.SetError(errors.New("provider down"))
	conn := sendemail.New(mockSendEmailProviders(client), docref.NewMemoryService())

	_, err := conn.Execute(context.Background(), map[string]any{
		"provider":      "sendgrid",
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
		"body":          "hello",
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, shared.ErrDeliveryUnknown), "an unclassified provider error is an unknown outcome")
	assert.False(t, errors.Is(err, shared.ErrUpstream), "never the retryable class")
}

func TestSendEmail_ProviderConstructorError_IsNotDelivered(t *testing.T) {
	t.Parallel()

	providers := map[string]sendemail.ProviderConstructor{
		"sendgrid": func(context.Context, map[string]any) (sendemail.ProviderClient, error) {
			return nil, errors.New("bad credentials")
		},
	}
	conn := sendemail.New(providers, docref.NewMemoryService())

	_, err := conn.Execute(context.Background(), map[string]any{
		"provider":      "sendgrid",
		"senderEmail":   "a@example.com",
		"receiverEmail": "b@example.com",
		"body":          "hello",
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, shared.ErrNotDelivered), "no client means nothing was sent")
	assert.False(t, errors.Is(err, shared.ErrUpstream), "never the retryable class")
}

func TestSendEmail_SameCredentialsDifferentSender_DoesNotShareCachedClient(t *testing.T) {
	t.Parallel()

	var built []string
	providers := map[string]sendemail.ProviderConstructor{
		"google-workspace": func(_ context.Context, params map[string]any) (sendemail.ProviderClient, error) {
			client := sendemail.NewMockSendEmailClient()
			built = append(built, "built-for-a-call")
			return client, nil
		},
	}
	conn := sendemail.New(providers, docref.NewMemoryService())

	baseInput := map[string]any{
		"provider":          "google-workspace",
		"serviceAccountKey": "same-service-account",
		"receiverEmail":     "b@example.com",
		"body":              "hello",
	}

	first := map[string]any{}
	for k, v := range baseInput {
		first[k] = v
	}
	first["senderEmail"] = "alice@example.com"
	_, err := conn.Execute(context.Background(), first)
	require.NoError(t, err)

	second := map[string]any{}
	for k, v := range baseInput {
		second[k] = v
	}
	second["senderEmail"] = "bob@example.com"
	_, err = conn.Execute(context.Background(), second)
	require.NoError(t, err)

	assert.Len(t, built, 2, "identical credentials but different senderEmail must not share a cached client — the client is bound to a specific impersonated mailbox at construction time")
}

func TestSendEmail_OutputNamesWhatWasSentToWhom(t *testing.T) {
	t.Parallel()

	ctx := shared.WithTenant(context.Background(), "t")
	content := []byte("pdf bytes")
	sum := sha256.Sum256(content)

	t.Run("a send with an attachment", func(t *testing.T) {
		t.Parallel()
		refs := docref.NewMemoryService()
		ref, err := refs.Create(ctx, "t", "application/pdf", content)
		require.NoError(t, err)
		conn := sendemail.New(mockSendEmailProviders(sendemail.NewMockSendEmailClient()), refs)

		out, err := conn.Execute(ctx, emailInput("attachments", []any{ref.ID}))
		require.NoError(t, err)
		assert.Equal(t, []string{"b@example.com"}, out["recipients"])
		assert.Equal(t, []map[string]string{{"name": "attachment-1.pdf", "sha256": hex.EncodeToString(sum[:])}}, out["attachments"])
	})

	t.Run("a duplicate does not know the hashes of its attachments", func(t *testing.T) {
		t.Parallel()
		refs := docref.NewMemoryService()
		ref, err := refs.Create(ctx, "t", "application/pdf", content)
		require.NoError(t, err)
		conn := sendemail.New(mockSendEmailProviders(sendemail.NewMockSendEmailClient()), refs, sendemail.WithSendIntents(sendintent.NewMemoryStore()))
		input := emailInput("messageKey", "welcome-1")
		input["attachments"] = []any{ref.ID}
		_, err = conn.Execute(ctx, input)
		require.NoError(t, err)

		out, err := conn.Execute(ctx, input)
		require.NoError(t, err)
		assert.Equal(t, []string{"b@example.com"}, out["recipients"])
		assert.NotContains(t, out, "attachments")
	})

	t.Run("a failed send names nobody", func(t *testing.T) {
		t.Parallel()
		conn := sendemail.New(mockSendEmailProviders(sendemail.NewMockSendEmailClient()), docref.NewMemoryService())
		out, err := conn.Execute(ctx, emailInput("provider", "aws-ses"))
		require.Error(t, err)
		assert.NotContains(t, out, "recipients")
		assert.NotContains(t, out, "attachments")
	})
}
