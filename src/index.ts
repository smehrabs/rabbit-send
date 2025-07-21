import { Core } from "@marboris/core";
import Joi from "joi";
import mongoose from "mongoose";
import swaggerJsdoc from "swagger-jsdoc";
import swaggerUi from "swagger-ui-express";
import {load} from 'cheerio';
import axios from 'axios';

const EXCHANGE_NAME = "delayed_exchange";

let swaggerPublicHtml: any = null;
let swaggerPublicError: any = null;

const swaggerEndPoint = "/api-docs"

const mongoUri = process.env.MONGO_URI || "mongodb://localhost:27017/rabbit";
let dynamicModel: mongoose.Model<any>;

async function connectToMongo() {
  if (!dynamicModel) {
    await mongoose.connect(mongoUri, {});
    const dynamicSchema = new mongoose.Schema({}, { strict: false });
    dynamicModel = mongoose.model('DynamicCollection', dynamicSchema);
    console.log('[local] Connected to MongoDB:', mongoUri);
  }
}

async function saveData(data: any) {
  const doc = new dynamicModel(data);
  await doc.save();
  return doc._id.toString();
}

async function fetchData(query: any = {}) {
  return await dynamicModel.find(query);
}

async function fetchDataWithPaging(limit = 10, page = 1) {
  const query = dynamicModel.find();
  if (limit > 0) query.limit(limit);
  if (page > 0) query.skip((page - 1) * (limit > 0 ? limit : 10));
  return await query.lean();
}

async function fetchDataById(id: string) {
  return await dynamicModel.findById(id);
}

async function updateDataById(id: string, data: any) {
  return await dynamicModel.findByIdAndUpdate(id, data, { new: true });
}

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
    // this.dbManager.c
    await connectToMongo();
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


async generateSwaggerPublicHtml() {
    try {
        const internalUrl = `http://localhost:${this.config.EnvConfig.PORT}${swaggerEndPoint}`;
        const response = await axios.get(internalUrl);
        let html = response.data;
        const $ = load(html);

        // Inline <link rel="stylesheet" href="...">
        const linkPromises: any = [];
        $('link[rel="stylesheet"][href]').each((i, el) => {
            const href: any = $(el).attr('href');
            let assetUrl = href;
            if (!/^https?:/.test(href)) {
                assetUrl = `http://localhost:${this.config.EnvConfig.PORT}${swaggerEndPoint}/${href.replace(/^\//, '')}`;
            }
            linkPromises.push(
                axios.get(assetUrl).then(resp => {
                    $(el).replaceWith(`<style>${resp.data}</style>`);
                }).catch(() => {
                    $(el).remove();
                })
            );
        });

        // Inline <script src="...">
        const scriptPromises: any = [];
        $('script[src]').each((i, el) => {
            const src: any = $(el).attr('src');
            let assetUrl = src;
            if (!/^https?:/.test(src)) {
                assetUrl = `http://localhost:${this.config.EnvConfig.PORT}${swaggerEndPoint}/${src.replace(/^\//, '')}`;
            }
            scriptPromises.push(
                axios.get(assetUrl).then(resp => {
                    $(el).replaceWith(`<script>${resp.data}</script>`);
                }).catch(() => {
                    $(el).remove();
                })
            );
        });

        await Promise.all([...linkPromises, ...scriptPromises]);
        swaggerPublicHtml = $.html();
        swaggerPublicError = null;
        console.log('Swagger public HTML inlined and cached.');
    } catch (err) {
        swaggerPublicHtml = null;
        swaggerPublicError = err;
        console.error('Failed to inline Swagger UI at startup:', err);
    }
}

  async server(messageSender: MessageSender) {
    await this.expressManager.start();

    // Swagger setup
    const swaggerDefinition = {
      openapi: "3.0.0",
      info: {
        title: "Alert Rabbit Sender API",
        version: "1.0.0",
        description: "API documentation for Alert Rabbit Sender",
      },
      servers: [
        {
          url: `/`,
        },
        {
          url: 'http://87.248.130.52:8080/api/v1/authc'
        }
      ],
      components: {
        securitySchemes: {
          bearerAuth: {
            type: 'http',
            scheme: 'bearer',
            bearerFormat: 'JWT',
          },
        },
      },
      security: [
        { bearerAuth: [] }
      ]
    };
    const options = {
      swaggerDefinition,
      apis: ["dist/*.js"], // Only this file contains JSDoc @swagger
    };
    const swaggerSpec = swaggerJsdoc(options);

    // Try to get the express app from expressManager
    const router = this.expressManager.getRouter();
    if (router) {
      router.use(swaggerEndPoint, swaggerUi.serve, swaggerUi.setup(swaggerSpec));
      console.log("Swagger UI is available at "+ swaggerEndPoint);

      router.get('/swagger-public', async (req, res) => {
        try {
            if (swaggerPublicHtml) {
                res.send(swaggerPublicHtml);
            } else {
                res.status(500).send('Swagger UI not available.' + (swaggerPublicError ? ' ' + swaggerPublicError : ''));
            }
        } catch (err) {
            res.status(500).send('Failed to load Swagger UI');
        }
    });

    setTimeout(async () => {
      await this.generateSwaggerPublicHtml();
  }, 5000);
    } else {
      console.warn("Could not find express app to mount Swagger UI. Please check expressManager implementation.");
    }

    /**
     * @swagger
     * /update_id:
     *   post:
     *     summary: Update data by ID
     *     description: Updates the data for a given ID
     *     requestBody:
     *       required: true
     *       content:
     *         application/json:
     *           schema:
     *             type: object
     *             required:
     *               - _id
     *               - status
     *             properties:
     *               _id:
     *                 type: string
     *                 description: Unique ID of the document to update
     *               status:
     *                 type: string
     *                 description: Status of the message (mail, apibot, sms)
     *               to:
     *                 type: string
     *                 description: Email address (required if status is mail)
     *               subject:
     *                 type: string
     *                 description: Subject of the email (required if status is mail)
     *               html:
     *                 type: string
     *                 description: HTML content of the email (required if status is mail)
     *               msg:
     *                 type: string
     *                 description: Message content (required if status is apibot)
     *               userId:
     *                 type: string
     *                 description: User ID (required if status is apibot)
     *               patternCode:
     *                 type: string
     *                 description: Pattern code (required if status is sms)
     *               vars:
     *                 type: object
     *                 description: Variables for SMS (required if status is sms)
     *                 properties:
     *                   code:
     *                     type: number
     *                     description: Code for SMS
     *               phone:
     *                 type: string
     *                 description: Phone number (required if status is sms)
     *           example:
     *             _id: "60d21b4667d0d8992e610c85"
     *             status: "mail"
     *             to: "mehrabshafae@gmail.com"
     *             subject: "Test"
     *             html: "<h1>Hello</h1>"
     *     responses:
     *       200:
     *         description: Successfully updated data
     *       400:
     *         description: Invalid input data
     *       500:
     *         description: Failed to update data
     */
    router.post("/update_id", async (req: any, res: any) => {
      const { error, value } = validateInputId(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { _id, ...updateData } = value;

      try {
        const data = await updateDataById(_id, updateData);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    /**
     * @swagger
     * /fetch_paging:
     *   post:
     *     summary: Fetch data with pagination
     *     description: Retrieves paginated data
     *     requestBody:
     *       required: true
     *       content:
     *         application/json:
     *           schema:
     *             type: object
     *             required:
     *               - limit
     *               - page
     *             properties:
     *               limit:
     *                 type: number
     *                 description: Number of items to fetch
     *               page:
     *                 type: number
     *                 description: Page number to fetch
     *           example:
     *             limit: 10
     *             page: 1
     *     responses:
     *       200:
     *         description: Successfully fetched data
     *       400:
     *         description: Invalid input data
     *       500:
     *         description: Failed to fetch data
     */
    router.post("/fetch_paging", async (req: any, res: any) => {
      const { error, value } = validateInputPaging(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { limit, page } = value;

      try {
        const data = await fetchDataWithPaging(limit, page);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    /**
     * @swagger
     * /fetch_id:
     *   post:
     *     summary: Fetch data by ID
     *     description: Retrieves data for a given ID
     *     requestBody:
     *       required: true
     *       content:
     *         application/json:
     *           schema:
     *             type: object
     *             required:
     *               - _id
     *             properties:
     *               _id:
     *                 type: string
     *                 description: Unique ID of the document to fetch
     *           example:
     *             _id: "60d21b4667d0d8992e610c85"
     *     responses:
     *       200:
     *         description: Successfully fetched data
     *       400:
     *         description: Invalid input data
     *       500:
     *         description: Failed to fetch data
     */
    router.post("/fetch_id", async (req: any, res: any) => {
      const { error, value } = validateInputId(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { _id } = value;

      try {
        const data = await fetchDataById(_id);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    /**
     * @swagger
     * /fetch:
     *   post:
     *     summary: Fetch data
     *     description: Retrieves data based on the provided query
     *     requestBody:
     *       required: false
     *       content:
     *         application/json:
     *           schema:
     *             type: object
     *             additionalProperties: true
     *           example:
     *             age: { $gt: 20 }
     *     responses:
     *       200:
     *         description: Successfully fetched data
     *       500:
     *         description: Failed to fetch data
     */
    router.post("/fetch", async (req: any, res: any) => {
      try {
        const data = await fetchData(req.body);
        res.status(200).json({ status: 200, data });
      } catch (err) {
        console.error("Error occurred during message sending:", err);
        res.status(500).json({ status: 500, message: "Failed to fetch." });
      }
    });

    /**
     * @swagger
     * /send:
     *   post:
     *     summary: Send a message
     *     description: Saves a message and sends it to the specified queue
     *     requestBody:
     *       required: true
     *       content:
     *         application/json:
     *           schema:
     *             type: object
     *             required:
     *               - queue
     *             properties:
     *               queue:
     *                 type: string
     *                 description: Name of the queue to send the message to
     *               delay:
     *                 type: number
     *                 description: Delay before sending the message (optional)
     *               status:
     *                 type: string
     *                 description: Status of the message (mail, apibot, sms)
     *               to:
     *                 type: string
     *                 description: Email address (required if status is mail)
     *               subject:
     *                 type: string
     *                 description: Subject of the email (required if status is mail)
     *               html:
     *                 type: string
     *                 description: HTML content of the email (required if status is mail)
     *               msg:
     *                 type: string
     *                 description: Message content (required if status is apibot)
     *               userId:
     *                 type: string
     *                 description: User ID (required if status is apibot)
     *               patternCode:
     *                 type: string
     *                 description: Pattern code (required if status is sms)
     *               vars:
     *                 type: object
     *                 description: Variables for SMS (required if status is sms)
     *                 properties:
     *                   code:
     *                     type: number
     *                     description: Code for SMS
     *               phone:
     *                 type: string
     *                 description: Phone number (required if status is sms)
     *           example:
     *             queue: "forvest"
     *             delay: 10000
     *             or: "For mail"
     *             status: "mail"
     *             to: "mehrabshafae@gmail.com"
     *             subject: "Test"
     *             html: "<h1>Hello</h1>"
     *             or1: "For apibot"
     *             status1: "apibot"
     *             msg: "Hello"
     *             userId: "5941066026"
     *             or2: "For sms"
     *             status2: "sms"
     *             patternCode: "3e61..."
     *             vars:
     *               code: 3000
     *             phone: "0900"
     *     responses:
     *       200:
     *         description: Message sent successfully
     *       400:
     *         description: Invalid input data
     *       500:
     *         description: Failed to send message
     */
    router.post("/send", async (req: any, res: any) => {
      const { error, value } = validateInput(req.body);
      if (error) {
        return res
          .status(400)
          .json({ status: 400, message: error.details[0].message });
      }

      const { queue, delay } = value;

      try {
        const objId = await saveData(req.body);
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
  });

  return schema.validate(data);
};

(async () => {
  await connectToMongo();
  const rabbitMQManager = new RabbitMQManager();
  const messageSender = new MessageSender(rabbitMQManager);
  await rabbitMQManager.init();
  await rabbitMQManager.server(messageSender);
})();
