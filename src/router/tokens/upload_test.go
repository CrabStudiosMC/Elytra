package tokens

import (
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
)

func TestUploadTokenRequiresUniqueIdentifier(t *testing.T) {
	payload := UploadPayload{
		Payload: jwt.Payload{ExpirationTime: jwt.NumericDate(time.Now().Add(time.Minute))},
	}
	if payload.IsUniqueRequest() {
		t.Fatal("upload token without a unique identifier was accepted")
	}
}
