package backup

import (
	"errors"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// storageForJob constructs the provider selected by the active backup job.
func storageForJob(job *raftcmdpb.BackupJob, credentialCipher ...*CredentialCipher) (backupinfra.Storage, error) {
	var key *CredentialCipher
	if len(credentialCipher) != 0 {
		key = credentialCipher[0]
	}
	credentials, err := key.open(job.GetJobId(), job.GetCredentials())
	if err != nil {
		return nil, err
	}
	dst := job.GetDestination()
	switch {
	case dst.GetS3() != nil:
		s3 := dst.GetS3()
		if credentials != nil && credentials.GetS3() == nil {
			return nil, errors.New("backup credentials do not match S3 destination")
		}
		var access, secret string
		if typed := credentials.GetS3(); typed != nil {
			access, secret = typed.GetAccessKeyId(), typed.GetSecretAccessKey()
		}

		return backupinfra.NewS3BackupStorage(s3.GetBucket(), s3.GetRegion(), s3.GetEndpoint(), access, secret)
	case dst.GetAzure() != nil:
		if credentials != nil && credentials.GetAzure() == nil {
			return nil, errors.New("backup credentials do not match Azure destination")
		}
		azure := dst.GetAzure()

		return backupinfra.NewAzureBackupStorage(azure.GetAccountName(), credentials.GetAzure().GetAccountKey(), azure.GetContainer(), azure.GetEndpoint())
	default:
		return nil, errors.New("unsupported remote backup destination")
	}
}
