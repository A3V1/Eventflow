FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod client.go ./
COPY examples/receiver/ ./examples/receiver/
RUN CGO_ENABLED=0 go build -trimpath -o /receiver ./examples/receiver

FROM scratch
COPY --from=build /receiver /receiver
USER 65532:65532
ENTRYPOINT ["/receiver"]
