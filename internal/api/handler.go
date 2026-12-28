package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/ssenthilnathan3/kvgo/internal/cluster"
	"github.com/ssenthilnathan3/kvgo/internal/store"
)

type Handler struct {
	Store   *store.Store
	Propose func(context.Context, string, string, string) error
}

func (h *Handler) CreateKey(ginCtx *gin.Context) {
	var values map[string]string
	if err := ginCtx.ShouldBindJSON(&values); err != nil {
		ginCtx.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if len(values) == 0 {
		ginCtx.JSON(http.StatusBadRequest, gin.H{"error": "request must contain at least one key"})
		return
	}
	if h.Propose == nil {
		ginCtx.JSON(http.StatusServiceUnavailable, gin.H{"error": "consensus is unavailable"})
		return
	}

	for key, value := range values {
		if key == "" {
			ginCtx.JSON(http.StatusBadRequest, gin.H{"error": "key cannot be empty"})
			return
		}
		if err := h.Propose(ginCtx.Request.Context(), "PUT", key, value); err != nil {
			writeProposalError(ginCtx, err)
			return
		}
	}
	ginCtx.JSON(http.StatusOK, gin.H{"message": "success"})
}

func (h *Handler) GetKey(ginCtx *gin.Context) {
	value, err := h.Store.Get(ginCtx.Param("key"))
	if err != nil {
		ginCtx.JSON(http.StatusNotFound, gin.H{"error": "key not found in database"})
		return
	}
	ginCtx.JSON(http.StatusOK, gin.H{"message": value})
}

func (h *Handler) DeleteKey(ginCtx *gin.Context) {
	key := ginCtx.Param("key")
	if key == "" {
		ginCtx.JSON(http.StatusBadRequest, gin.H{"error": "key cannot be empty"})
		return
	}
	if h.Propose == nil {
		ginCtx.JSON(http.StatusServiceUnavailable, gin.H{"error": "consensus is unavailable"})
		return
	}
	if err := h.Propose(ginCtx.Request.Context(), "DELETE", key, ""); err != nil {
		writeProposalError(ginCtx, err)
		return
	}
	ginCtx.JSON(http.StatusOK, gin.H{"message": "success"})
}

func writeProposalError(ginCtx *gin.Context, err error) {
	switch {
	case errors.Is(err, cluster.ErrNotLeader):
		ginCtx.JSON(http.StatusConflict, gin.H{"error": "writes must be sent to the current leader"})
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		ginCtx.JSON(http.StatusServiceUnavailable, gin.H{"error": "consensus commit timed out"})
	default:
		ginCtx.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	}
}
