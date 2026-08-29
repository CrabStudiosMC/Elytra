package backup

import "testing"

func TestRusticS3RepositoryAbsenceClassification(t *testing.T) {
	for _, output := range []string{
		"No repository config file found",
		"fatal: repository does not exist",
	} {
		if !rusticS3RepositoryIsAbsent(output) {
			t.Fatalf("known missing-repository output was not classified as absent: %q", output)
		}
	}

	for _, output := range []string{
		"request failed: dial tcp: lookup s3.example.invalid: host not found",
		"authentication provider not found",
		"endpoint returned 404 Not Found",
		"AccessDenied: repository credentials are invalid",
		"exit status 1",
	} {
		if rusticS3RepositoryIsAbsent(output) {
			t.Fatalf("transient or authentication failure was classified as absent: %q", output)
		}
	}
}
