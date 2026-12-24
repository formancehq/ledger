package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// EventSinkSpec declares one sink in the referenced Ledger cluster.
// +kubebuilder:validation:XValidation:rule="has(self.nats) != has(self.kafka)",message="exactly one of nats or kafka must be set"
type EventSinkSpec struct {
	// ClusterRef names a Cluster in the same namespace.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="clusterRef is immutable"
	ClusterRef EventSinkClusterRef `json:"clusterRef"`

	// NATS configures the JetStream destination.
	// +optional
	NATS *EventSinkNATSSpec `json:"nats,omitempty"`

	// Kafka configures the Kafka destination.
	// +optional
	Kafka *EventSinkKafkaSpec `json:"kafka,omitempty"`

	// Format is the event serialization format.
	// +kubebuilder:default=json
	// +kubebuilder:validation:Enum=json;protobuf
	// +optional
	Format string `json:"format,omitempty"`

	// BatchSize is the maximum number of events per batch. Zero uses Ledger's default.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100000
	// +optional
	BatchSize *int32 `json:"batchSize,omitempty"`

	// BatchDelayMs is the maximum delay before a partial batch is published.
	// +kubebuilder:validation:Minimum=0
	// +optional
	BatchDelayMs *int64 `json:"batchDelayMs,omitempty"`

	// EventTypes filters events. Empty selects all event types.
	// +optional
	// +listType=set
	// +kubebuilder:validation:items:Enum=COMMITTED_TRANSACTION;REVERTED_TRANSACTION;SAVED_METADATA;DELETED_METADATA;CREATED_LEDGER;DELETED_LEDGER;SKIPPED_ORDER;ACCOUNT_METADATA_UPDATED
	EventTypes []string `json:"eventTypes,omitempty"`
}

type EventSinkClusterRef struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

type EventSinkNATSSpec struct {
	// URL is the NATS URL. Credentials must be referenced from a Secret in a later API revision.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^nats://[^@]+$`
	URL string `json:"url"`

	// Topic is the subject prefix.
	// +kubebuilder:validation:MinLength=1
	Topic string `json:"topic"`
}

// EventSinkKafkaSpec configures a Kafka producer with optional SASL authentication.
// +kubebuilder:validation:XValidation:rule="has(self.saslMechanism) == has(self.credentialsSecretRef)",message="saslMechanism and credentialsSecretRef must be set together"
// +kubebuilder:validation:XValidation:rule="!has(self.saslMechanism) || (has(self.tls) && self.tls)",message="SASL requires TLS"
type EventSinkKafkaSpec struct {
	// Brokers lists bootstrap addresses in host:port form.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:items:Pattern=`^([a-zA-Z0-9._-]+|\[[0-9a-fA-F:]+\]):[0-9]{1,5}$`
	Brokers []string `json:"brokers"`

	// Topic receives the Ledger events.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=249
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9._-]+$`
	Topic string `json:"topic"`

	// TLS enables transport encryption for the broker connection.
	// +optional
	TLS bool `json:"tls,omitempty"`

	// SASLMechanism authenticates the producer using CredentialsSecretRef.
	// +kubebuilder:validation:Enum=PLAIN;SCRAM-SHA-256;SCRAM-SHA-512
	// +optional
	SASLMechanism string `json:"saslMechanism,omitempty"`

	// CredentialsSecretRef supplies the SASL username and password.
	// +optional
	CredentialsSecretRef *EventSinkCredentialsSecretRef `json:"credentialsSecretRef,omitempty"`
}

type EventSinkCredentialsSecretRef struct {
	// Name identifies a Secret in the EventSink namespace with username and password
	// keys and the ledger.formance.com/event-sink annotation set to the EventSink name.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`
}

type EventSinkStatus struct {
	// CredentialsSecretUID identifies the Secret used for the last applied credentials.
	// +optional
	CredentialsSecretUID string `json:"credentialsSecretUID,omitempty"`
	// CredentialsSecretResourceVersion is the version of that Secret.
	// +optional
	CredentialsSecretResourceVersion string `json:"credentialsSecretResourceVersion,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Cursor is the last published event sequence.
	// +optional
	Cursor uint64 `json:"cursor,omitempty"`
	// Error is Ledger's current delivery error, if any.
	// +optional
	Error string `json:"error,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=esink
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.clusterRef.name`
// +kubebuilder:printcolumn:name="Synced",type=string,JSONPath=`.status.conditions[?(@.type=="Synced")].status`

// EventSink owns one Ledger runtime sink by its Kubernetes UID.
type EventSink struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   EventSinkSpec   `json:"spec"`
	Status EventSinkStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

type EventSinkList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []EventSink `json:"items"`
}

func init() {
	SchemeBuilder.Register(&EventSink{}, &EventSinkList{})
}
