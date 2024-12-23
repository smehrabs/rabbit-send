# Sender

+ Create .env OR .env.dev (--dev)
+ Put amqp link in env
+ You can set queue with --queue
+ Install: https://github.com/rabbitmq/rabbitmq-delayed-message-exchange

## Run
+ yarn
+ npx tsc
+ node . --debug --dev --queue example_queue

## Port
Note: پورت باید در هنگام اجرای برنامه مشخص شود!
مثلا:
node . --port 3300
یا
.env/.env.dev :
port=3300

## Developer mode
Note: درصورتی که میخواهید مقدار ها را روی فایل دولوپر بزارید.. فلگ دولوپر به برنامه بدهید:
.env.dev
node . --dev

## Example usage
router: /send  &&  body:
```
{
  "status": "sms", // main, apibot, sms
  "to": "mehrabshafae@gmail.com",
  "subject": "Test",
  "html": "<h1>Hello</h1>",
  "patternCode": "3e61w8d1wi1vpwe",
  "vars": {
      "code": 8585
  },
  "delay": 1000,
  "queue": "mrb",
  "phone": "09365394475"
}
```
