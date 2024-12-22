# Sender

+ Create .env OR .env.dev (--dev)
+ Put amqp link in env
+ You can set queue with --queue
+ Install: https://github.com/rabbitmq/rabbitmq-delayed-message-exchange

## Example
+ yarn
+ npx tsc
+ node . --debug --dev --queue example_queue
