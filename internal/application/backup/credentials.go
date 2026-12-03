package backup

import (
	"errors"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// storageForJob constructs the provider selected by the active backup job.
func storageForJob(job *raftcmdpb.BackupJob) (backupinfra.Storage, error) {
	dst := job.GetDestination()
	switch {
	case dst.GetS3() != nil:
		s3 := dst.GetS3()
		if job.GetCredentials() != nil && job.GetCredentials().GetS3() == nil {
			return nil, errors.New("backup credentials do not match S3 destination")
		}
		var access, secret string
		if typed := job.GetCredentials().GetS3(); typed != nil {
			access, secret = typed.GetAccessKeyId(), typed.GetSecretAccessKey()
		}

		return backupinfra.NewS3BackupStorage(s3.GetBucket(), s3.GetRegion(), s3.GetEndpoint(), access, secret)
	case dst.GetAzure() != nil:
		if job.GetCredentials().GetAzure() == nil {
			return nil, errors.New("azure backup job has no Azure credentials envelope")
		}
		azure := dst.GetAzure()

		return backupinfra.NewAzureBackupStorage(azure.GetAccountName(), job.GetCredentials().GetAzure().GetAccountKey(), azure.GetContainer(), azure.GetEndpoint())
	default:
		return nil, errors.New("unsupported remote backup destination")
	}
}
