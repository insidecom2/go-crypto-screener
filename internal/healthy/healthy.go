package healthy

import (
	"net/http"

	"github.com/labstack/echo/v4"
)

func Healthy(c echo.Context) error {
	return c.JSON(http.StatusOK, map[string]string{"status": "ok"})
}
