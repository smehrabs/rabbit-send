import { Core } from "@marboris/core";
import Joi from "joi";
import mongoose from "mongoose";

const EXCHANGE_NAME = "delayed_exchange";

class RabbitMQManager extends Core {
  channel: any;
  Main() {
    this.channel = null;
  }

  async init() {
    if (!this.config.EnvConfig.amqp) {
      // لینک اتصال به rabbit اجباری است
      throw new Error("[env] amqp is required.");
    }
    try {
      await this.amqpManager.connect(this.config.EnvConfig.amqp); // connect to rabbit
      this.channel = this.amqpManager.getChannel(); // get the rabbit channel
      console.log("RabbitMQ connection and channel created.");
    } catch (err) {
      console.error("Error initializing RabbitMQ:", err);
      throw err;
    }

    // database
    await this.dbManager.connect();
  }

  async assertQueues(queue: string) {
    if (!this.channel || !queue) {
      throw new Error("Channel is not initialized.");
    }

    try {
      await this.channel.assertExchange(EXCHANGE_NAME, "x-delayed-message", {
        // x-delayed-message پلاگین
        durable: true, // پیام بعد از خاموشی سرور.. از صف حذف نمیشود
        arguments: {
          "x-delayed-type": "direct",
        },
      });

      await this.channel.assertQueue(queue, { durable: true });
      await this.channel.bindQueue(queue, EXCHANGE_NAME, "");
      console.log(`Queues asserted and bound for queue: ${queue}`);
    } catch (err) {
      console.error("Error asserting queues:", err);
      throw err;
    }
  }

  async close() {
    await this.amqpManager.close();
    console.log("RabbitMQ connection closed.");
  }

  getConfig() {
    return this.config;
  }
  getExpress() {
    return this.expressManager;
  }

  async server(messageSender: MessageSender) {
    await this.expressManager.start();

    const router = this.expressManager.getRouter();

    router.post("/update_id", async (req: any, res: any) => {
      const { error, value } = validateInputId(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { _id, ...updateData } = value;

      try {
        const data = await this.dbManager.updateDataById(_id, updateData);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    router.post("/fetch_paging", async (req: any, res: any) => {
      const { error, value } = validateInputPaging(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { limit, page } = value;

      try {
        const data = await this.dbManager.fetchDataWithPaging(limit, page);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    router.post("/fetch_id", async (req: any, res: any) => {
      const { error, value } = validateInputId(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { _id } = value;

      try {
        const data = await this.dbManager.fetchDataById(_id);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    router.post("/fetch", async (req: any, res: any) => {
      try {
        const data = await this.dbManager.fetchData(req.body);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    router.post("/send", async (req: any, res: any) => {
      const { error, value } = validateInput(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { queue, delay } = value;

      try {
        const objId = await this.dbManager.saveData(req.body);
        console.log("objid: " + objId);
        await messageSender.sendMessage(
          objId,
          queue || this.config.Args.queue,
          delay
        );
        res.status(200).json({
          status: 200,
          message: "Message save successfully.",
          _id: objId,
        });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res
          .status(500)
          .json({ status: 500, message: "Failed to send message." });
      }
    });

    void this.expressManager.addRoute("/", router);
  }
}

class MessageSender {
  private rabbitMQManager: RabbitMQManager;

  constructor(rabbitMQManager: RabbitMQManager) {
    this.rabbitMQManager = rabbitMQManager;
  }

  /**
   * این فانکشن صف را ایجاد و پیام را به صف ارسال میکند و صف را میبندد
   * بستن هر صف بعد از ارسال پیام اجباری هست.. چون همه پیام ها یک صف مشخص ندارند که یک صف همیشه باز بماند
   * @param message پیامی که قراره به صف ارسال بشه
   * @param queue // نام صف
   * @param delayMs // تاخیر به میلی ثانیه
   * @param retries // تلاش ها برای ارسال ناموفق
   */
  async sendMessage(message: string, queue: string, delayMs = 0, retries = 3) {
    try {
      await this.rabbitMQManager.init(); // باید هربار دوباره وصل بشه
      await this.rabbitMQManager.assertQueues(queue);

      if (!this.rabbitMQManager.channel) {
        throw new Error("Channel is not initialized.");
      }

      this.rabbitMQManager.channel.publish(
        EXCHANGE_NAME,
        "",
        Buffer.from(message),
        {
          persistent: true,
          headers: {
            "x-delay": delayMs,
          },
        }
      );
      console.log(
        `Sent message to queue '${queue}_delay' with delay of ${delayMs}ms`
      );
      // await this.rabbitMQManager.close();
    } catch (err) {
      console.warn("Error sending message:", err);
      if (retries > 0) {
        console.log(`Retrying... (${4 - retries})`);
        await this.sendMessage(message, queue, delayMs, retries - 1);
      } else {
        console.error("Failed after retries:", err);
      }
    }
  }
}

// check the msg inputs
const validateInput = (data: any) => {
  const schema = Joi.object({
    queue: Joi.string().optional(), // بررسی نام صف. رشته
    delay: Joi.number().integer().min(0).default(0), // بررسی تاخیر. عدد صحیح
  }).unknown();

  return schema.validate(data);
};

const validateInputId = (data: any) => {
  const schema = Joi.object({
    _id /* یونیک ایدی دیتابیس */: Joi.string()
      .custom((value, helpers) => {
        if (!mongoose.Types.ObjectId.isValid(value)) {
          return helpers.error("any.invalid");
        }
        return value;
      })
      .required(),
  }).unknown();

  return schema.validate(data);
};

const validateInputPaging = (data: any) => {
  // limit?: number, page?: number
  const schema = Joi.object({
    limit: Joi.number().optional().default(0),
    page: Joi.number().optional().default(0),
  }).unknown();

  return schema.validate(data);
};

(async () => {
  const rabbitMQManager = new RabbitMQManager();
  const messageSender = new MessageSender(rabbitMQManager);
  await rabbitMQManager.init();
  await rabbitMQManager.server(messageSender);
})();
