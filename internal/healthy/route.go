package healthy

import (
	"github.com/labstack/echo/v4"
)

func Register(g *echo.Group) {
	g.GET("/healthy", Healthy)
}
