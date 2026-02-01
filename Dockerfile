# Builds the Go app
FROM golang:1.21
#Create and switch to /app directory
WORKDIR /app
# Copy your code into /app
COPY . .
# Build the binary (name it "main")
RUN go build -o main .
# Run the binary when container starts
CMD ["./main"]