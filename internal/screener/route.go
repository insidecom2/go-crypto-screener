package screener

import (
	"net/http"

	"github.com/labstack/echo/v4"
)

func Register(g *echo.Group, cache *Cache) {
	g.GET("/screener", func(c echo.Context) error {
		payload, ready := cache.Get()
		if !ready {
			c.Response().Header().Set("Retry-After", "5")
			return c.JSON(http.StatusServiceUnavailable, map[string]string{
				"status": "warming_up",
			})
		}
		return c.JSON(http.StatusOK, payload)
	})
}
