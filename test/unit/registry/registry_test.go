package registry_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-connectors/v2/pkg/registry"
)

func TestAll_ThreeAuthorableTypes(t *testing.T) {
	t.Parallel()

	defs := registry.All()
	require.Len(t, defs, 3)

	wantTypes := []string{
		registry.TypeStorage,
		registry.TypeSendEmail,
		registry.TypeRestCall,
	}
	for _, want := range wantTypes {
		def, ok := defs[want]
		assert.True(t, ok, "missing definition for %q", want)
		assert.Equal(t, want, def.Type)
		assert.NotEmpty(t, def.DisplayName)
		assert.NotEmpty(t, def.Inputs)
		assert.NotEmpty(t, def.Outputs)
		assert.NotEmpty(t, def.Retry)
	}
	for _, absent := range []string{registry.TypeChatNotify, registry.TypeSQLQuery, registry.TypeDocumentExtract} {
		assert.NotContains(t, defs, absent, "%s cannot be authored", absent)
	}
}

// chat-notify is not authorable but connectors.New still builds it: Lookup
// keeps its definition (and unsafe policy) reachable for DecideRetry.
func TestLookup(t *testing.T) {
	t.Parallel()

	for typ, want := range registry.All() {
		got, ok := registry.Lookup(typ)
		require.True(t, ok, typ)
		assert.Equal(t, want, got, typ)
	}
	chat, ok := registry.Lookup(registry.TypeChatNotify)
	require.True(t, ok)
	assert.Equal(t, registry.ChatNotifyDefinition(), chat)
	assert.Equal(t, registry.TypeChatNotify, chat.Type)

	for _, typ := range []string{registry.TypeSQLQuery, registry.TypeDocumentExtract, "", "nope"} {
		_, ok := registry.Lookup(typ)
		assert.False(t, ok, typ)
	}
}

// Lookup serves definitions built once; what it returns is a copy, so a
// caller modifying it (slices included) never changes what the next call sees.
func TestLookup_ReturnsIndependentCopies(t *testing.T) {
	t.Parallel()

	for _, typ := range []string{registry.TypeStorage, registry.TypeSendEmail, registry.TypeRestCall, registry.TypeChatNotify} {
		first, ok := registry.Lookup(typ)
		require.True(t, ok, typ)
		require.NotEmpty(t, first.Inputs, typ)
		want, _ := registry.Lookup(typ)

		first.Retry = "changed"
		first.Inputs[0].Name = "changed"
		first.Outputs = append(first.Outputs[:0], registry.Field{Name: "changed"})
		for i := range first.Inputs {
			for j := range first.Inputs[i].EnumValues {
				first.Inputs[i].EnumValues[j] = "changed"
			}
			for j := range first.Inputs[i].Providers {
				first.Inputs[i].Providers[j] = "changed"
			}
		}

		again, ok := registry.Lookup(typ)
		require.True(t, ok, typ)
		assert.Equal(t, want, again, typ)
	}
}

func TestAll_RetryPolicies(t *testing.T) {
	t.Parallel()

	defs := registry.All()
	assert.Equal(t, registry.RetryPolicySafe, defs[registry.TypeStorage].Retry)
	assert.Equal(t, registry.RetryPolicyNotDelivered, defs[registry.TypeSendEmail].Retry)
	assert.Equal(t, registry.RetryPolicyConditional, defs[registry.TypeRestCall].Retry)
	assert.Equal(t, registry.RetryPolicyUnsafe, registry.ChatNotifyDefinition().Retry)
}

func fieldByName(t *testing.T, fields []registry.Field, name string) registry.Field {
	t.Helper()
	for _, f := range fields {
		if f.Name == name {
			return f
		}
	}
	t.Fatalf("field %q not found", name)
	return registry.Field{}
}

func hasField(fields []registry.Field, name string) bool {
	for _, f := range fields {
		if f.Name == name {
			return true
		}
	}
	return false
}

func TestAll_FieldContents(t *testing.T) {
	t.Parallel()

	defs := registry.All()

	t.Run("storage", func(t *testing.T) {
		t.Parallel()
		in, out := defs[registry.TypeStorage].Inputs, defs[registry.TypeStorage].Outputs
		provider := fieldByName(t, in, "provider")
		assert.Equal(t, registry.FieldKindEnum, provider.Kind)
		assert.True(t, provider.Required, "every call names its provider: there is no default (LLD Decision #20)")
		assert.Equal(t, []string{"aws-s3", "azure-blob", "gcp-gcs", "google-drive"}, provider.EnumValues)
		assert.True(t, fieldByName(t, in, "accessKey").IsSecretRef())
		assert.True(t, fieldByName(t, in, "secretKey").IsSecretRef())
		for _, name := range []string{"azureAccountName", "azureAccountKey", "gcpServiceAccountKey", "driveServiceAccountKey"} {
			f := fieldByName(t, in, name)
			assert.Truef(t, f.IsSecretRef(), "%s must be a secret ref", name)
			assert.NotEmptyf(t, f.Condition, "%s must declare which provider it's scoped to", name)
		}
		assert.Equal(t, registry.FieldKindString, fieldByName(t, in, "projectId").Kind)
		op := fieldByName(t, in, "operation")
		assert.Equal(t, registry.FieldKindEnum, op.Kind)
		assert.ElementsMatch(t, []string{"fetch", "upload", "delete"}, op.EnumValues)
		assert.True(t, op.Required)
		assert.Equal(t, registry.FieldKindTimestamp, fieldByName(t, out, "fetchedAt").Kind)
	})

	t.Run("send-email", func(t *testing.T) {
		t.Parallel()
		in, out := defs[registry.TypeSendEmail].Inputs, defs[registry.TypeSendEmail].Outputs
		provider := fieldByName(t, in, "provider")
		assert.Equal(t, registry.FieldKindEnum, provider.Kind)
		assert.True(t, provider.Required, "every call names its provider: there is no default (LLD Decision #20)")
		assert.Equal(t, []string{"sendgrid", "aws-ses", "microsoft-365", "google-workspace"}, provider.EnumValues)
		assert.True(t, fieldByName(t, in, "apiKey").IsSecretRef())
		assert.True(t, fieldByName(t, in, "accessKey").IsSecretRef())
		assert.True(t, fieldByName(t, in, "secretKey").IsSecretRef())
		assert.True(t, fieldByName(t, in, "clientSecret").IsSecretRef())
		assert.True(t, fieldByName(t, in, "serviceAccountKey").IsSecretRef())
		assert.False(t, fieldByName(t, in, "tenantId").IsSecretRef(), "tenantId is an identifier, not a credential")
		assert.False(t, fieldByName(t, in, "clientId").IsSecretRef(), "clientId is an identifier, not a credential")
		for _, name := range []string{"apiKey", "accessKey", "secretKey", "region", "tenantId", "clientId", "clientSecret", "serviceAccountKey"} {
			assert.NotEmptyf(t, fieldByName(t, in, name).Condition, "%s must declare which provider it's scoped to", name)
		}
		ct := fieldByName(t, in, "contentType")
		assert.Equal(t, registry.FieldKindEnum, ct.Kind)
		assert.ElementsMatch(t, []string{"text/plain", "text/html"}, ct.EnumValues)
		assert.Equal(t, registry.FieldKindTimestamp, fieldByName(t, out, "sentAt").Kind)
		assert.Equal(t, registry.FieldKindList, fieldByName(t, out, "recipients").Kind)
		assert.Equal(t, registry.FieldKindList, fieldByName(t, out, "attachments").Kind)
	})

	t.Run("rest-call", func(t *testing.T) {
		t.Parallel()
		in, out := defs[registry.TypeRestCall].Inputs, defs[registry.TypeRestCall].Outputs
		assert.Equal(t, registry.FieldKindString, fieldByName(t, out, "method").Kind)
		assert.Equal(t, registry.FieldKindBool, fieldByName(t, out, "bodyTruncated").Kind)
		alias := fieldByName(t, in, "endpointAlias")
		assert.Equal(t, registry.FieldKindString, alias.Kind)
		assert.True(t, alias.Required)
		for _, f := range in {
			assert.False(t, f.IsSecretRef(), "rest-call has no per-tenant secret fields (%s)", f.Name)
		}
	})

	t.Run("chat-notify", func(t *testing.T) {
		t.Parallel()
		in := registry.ChatNotifyDefinition().Inputs
		assert.False(t, hasField(in, "provider"), "no real per-provider implementation exists yet")
		assert.True(t, fieldByName(t, in, "authToken").IsSecretRef())
		method := fieldByName(t, in, "method")
		assert.Equal(t, registry.FieldKindEnum, method.Kind)
		assert.ElementsMatch(t, []string{"create-channel", "invite-to-channel", "post-message"}, method.EnumValues)
		visibility := fieldByName(t, in, "visibility")
		assert.Equal(t, registry.FieldKindEnum, visibility.Kind)
		assert.NotEmpty(t, visibility.EnumValues, "visibility must declare its enum values")
		assert.ElementsMatch(t, []string{"public", "private"}, visibility.EnumValues)
	})
}

func TestIsIdempotentMethod(t *testing.T) {
	t.Parallel()

	assert.True(t, registry.IsIdempotentMethod("GET"))
	assert.True(t, registry.IsIdempotentMethod("get"))
	assert.True(t, registry.IsIdempotentMethod("PUT"))
	assert.True(t, registry.IsIdempotentMethod("DELETE"))
	assert.False(t, registry.IsIdempotentMethod("POST"))
	assert.False(t, registry.IsIdempotentMethod("PATCH"))
	assert.False(t, registry.IsIdempotentMethod(""))
}

func TestSecretRefDescriptions_DoNotClaimAuthorSupplied(t *testing.T) {
	for _, def := range registry.All() {
		for _, f := range def.Inputs {
			if f.IsSecretRef() {
				assert.NotContains(t, strings.ToLower(f.Description), "author-supplied", "%s.%s", def.Type, f.Name)
			}
		}
	}
}

func TestStorage_HardeningFields(t *testing.T) {
	t.Parallel()

	def := registry.All()[registry.TypeStorage]
	assert.Equal(t, "required for aws-s3", fieldByName(t, def.Inputs, "region").Condition)
	assert.Equal(t, "optional, gcp-gcs", fieldByName(t, def.Inputs, "projectId").Condition)

	in := fieldByName(t, def.Inputs, "contentEncoding")
	assert.Equal(t, registry.FieldKindEnum, in.Kind)
	assert.Equal(t, []string{"utf-8", "base64"}, in.EnumValues)

	out := fieldByName(t, def.Outputs, "contentEncoding")
	assert.Equal(t, registry.FieldKindEnum, out.Kind)
	assert.Equal(t, []string{"utf-8", "base64"}, out.EnumValues)
	assert.NotContains(t, def.Description, "S3-compatible")
}

// Every field a connector reads or returns is in its definition: the
// registry is the contract definition_service validates authored workflows
// against, so a field missing here could never be authored or mapped.
func TestDefinitions_CoverFieldsTheConnectorsUse(t *testing.T) {
	t.Parallel()

	storage := registry.All()[registry.TypeStorage]
	contentType := fieldByName(t, storage.Inputs, "contentType")
	assert.Equal(t, registry.FieldKindString, contentType.Kind)
	assert.Equal(t, "only for upload", contentType.Condition)

	email := registry.All()[registry.TypeSendEmail]
	warning := fieldByName(t, email.Outputs, "sendIntentWarning")
	assert.Equal(t, registry.FieldKindString, warning.Kind)
}

func secretFieldNames(fields []registry.Field) []string {
	names := make([]string, 0, len(fields))
	for _, f := range fields {
		names = append(names, f.Name)
	}
	return names
}

func TestDefinition_SecretFieldsPerProvider(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		typ         string
		provider    string
		wantSecrets []string
	}{
		{
			name:        "storage aws-s3",
			typ:         registry.TypeStorage,
			provider:    "aws-s3",
			wantSecrets: []string{"accessKey", "secretKey"},
		},
		{
			name:        "storage azure-blob",
			typ:         registry.TypeStorage,
			provider:    "azure-blob",
			wantSecrets: []string{"azureAccountName", "azureAccountKey"},
		},
		{
			name:        "storage gcp-gcs",
			typ:         registry.TypeStorage,
			provider:    "gcp-gcs",
			wantSecrets: []string{"gcpServiceAccountKey"},
		},
		{
			name:        "storage google-drive",
			typ:         registry.TypeStorage,
			provider:    "google-drive",
			wantSecrets: []string{"driveServiceAccountKey"},
		},
		{
			name:        "send-email sendgrid",
			typ:         registry.TypeSendEmail,
			provider:    "sendgrid",
			wantSecrets: []string{"apiKey"},
		},
		{
			name:        "send-email aws-ses",
			typ:         registry.TypeSendEmail,
			provider:    "aws-ses",
			wantSecrets: []string{"accessKey", "secretKey"},
		},
		{
			name:        "send-email microsoft-365",
			typ:         registry.TypeSendEmail,
			provider:    "microsoft-365",
			wantSecrets: []string{"clientSecret"},
		},
		{
			name:        "send-email google-workspace",
			typ:         registry.TypeSendEmail,
			provider:    "google-workspace",
			wantSecrets: []string{"serviceAccountKey"},
		},
		{
			name:        "storage unknown provider",
			typ:         registry.TypeStorage,
			provider:    "nope",
			wantSecrets: []string{},
		},
		{
			name:        "rest-call has none",
			typ:         registry.TypeRestCall,
			provider:    "",
			wantSecrets: []string{},
		},
		{
			name:        "chat-notify applies to every provider",
			typ:         registry.TypeChatNotify,
			provider:    "",
			wantSecrets: []string{"authToken"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			def, ok := registry.Lookup(tt.typ)
			require.True(t, ok)
			assert.Equal(t, tt.wantSecrets, secretFieldNames(def.SecretFields(tt.provider)))
		})
	}
}

func TestDefinitions_ProvidersNameRealProviders(t *testing.T) {
	t.Parallel()

	for typ, def := range registry.All() {
		var providers []string
		if hasField(def.Inputs, "provider") {
			providers = fieldByName(t, def.Inputs, "provider").EnumValues
		}
		for _, f := range def.Inputs {
			for _, p := range f.Providers {
				assert.Contains(t, providers, p, "%s.%s", typ, f.Name)
			}
			if f.IsSecretRef() && len(providers) > 0 {
				assert.NotEmpty(t, f.Providers, "%s.%s names its providers", typ, f.Name)
			}
		}
	}
}
