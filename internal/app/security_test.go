package app

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestValidateExposureAllowsLoopback(t *testing.T) {
	t.Setenv("KVGO_ALLOW_INSECURE_NETWORK", "")
	if err := validateExposure("127.0.0.1", false); err != nil {
		t.Fatal(err)
	}
}

func TestValidateExposureRejectsPlaintextNetwork(t *testing.T) {
	t.Setenv("KVGO_ALLOW_INSECURE_NETWORK", "")
	if err := validateExposure("0.0.0.0", false); err == nil {
		t.Fatal("expected plaintext non-loopback exposure to be rejected")
	}
}

func TestBearerAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(bearerAuth("secret"))
	router.GET("/", func(ctx *gin.Context) { ctx.Status(http.StatusNoContent) })

	unauthorized := httptest.NewRecorder()
	router.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", unauthorized.Code)
	}

	authorized := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	request.Header.Set("Authorization", "Bearer secret")
	router.ServeHTTP(authorized, request)
	if authorized.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", authorized.Code)
	}
}
