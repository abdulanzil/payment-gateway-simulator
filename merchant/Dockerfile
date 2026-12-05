FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.su[m] ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /bin/merchant .

FROM alpine:3.20
COPY --from=build /bin/merchant /bin/merchant
ENTRYPOINT ["/bin/merchant"]
