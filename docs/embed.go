// Package docs 把接口规范打进二进制：容器里不挂卷也能访问 /docs/。
// 规范是"契约的一部分"，跟着代码走比跟着部署目录走更可靠。
package docs

import _ "embed"

//go:embed openapi.json
var OpenAPI []byte

//go:embed swagger.html
var SwaggerHTML []byte

//go:embed errors.md
var ErrorsMD []byte
