package controller

import (
	"context"
	"encoding/json"
	"errors"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

const eventSinkSecretAnnotation = "ledger.formance.com/event-sink"

// The list command masks passwords. Track the last acknowledged add by Secret
// identity and revision, never by persisting a credential or its digest.
type sinkCredentials struct {
	uid, version string
	stdin        []byte
}

func (c sinkCredentials) matches(status ledgerv1alpha1.EventSinkStatus) bool {
	return c.uid == status.CredentialsSecretUID && c.version == status.CredentialsSecretResourceVersion
}

func (r *EventSinkReconciler) kafkaCredentials(ctx context.Context, sink *ledgerv1alpha1.EventSink) (sinkCredentials, error) {
	k := sink.Spec.Kafka
	if k == nil || k.CredentialsSecretRef == nil {
		return sinkCredentials{}, nil
	}

	var secret corev1.Secret
	key := client.ObjectKey{Namespace: sink.Namespace, Name: k.CredentialsSecretRef.Name}
	if err := r.Get(ctx, key, &secret); err != nil {
		return sinkCredentials{}, errors.New("cannot read Kafka credentials Secret")
	}
	if secret.Annotations[eventSinkSecretAnnotation] != sink.Name || !secret.DeletionTimestamp.IsZero() {
		return sinkCredentials{}, errors.New("the Kafka credentials Secret must be active and annotated for this EventSink")
	}
	user, password := secret.Data["username"], secret.Data["password"]
	if len(user) == 0 || len(password) == 0 || !utf8.Valid(user) || !utf8.Valid(password) {
		return sinkCredentials{}, errors.New("the Kafka credentials Secret requires nonempty UTF-8 username and password")
	}
	input, err := json.Marshal(map[string]string{"username": string(user), "password": string(password)})
	if err != nil {
		return sinkCredentials{}, errors.New("cannot encode Kafka credentials")
	}

	return sinkCredentials{uid: string(secret.UID), version: secret.ResourceVersion, stdin: input}, nil
}
