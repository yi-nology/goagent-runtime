# 参考节点镜像（runtime#180 示例；生产部署换宿主自己的模型与工具后按同形构建）。
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/cluster-k8s ./examples/cluster-k8s

FROM alpine:3.21
RUN adduser -D -u 10001 app
COPY --from=build /out/cluster-k8s /usr/local/bin/cluster-k8s
USER app
ENTRYPOINT ["/usr/local/bin/cluster-k8s"]
