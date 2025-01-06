# Use an official Node.js 16 image as the base image
FROM node:22

# Set the working directory in the container to /app
WORKDIR /app

# Copy the package.json and package-lock.json files to the container
COPY package*.json ./

# Install the application's dependencies
RUN npm i

# Copy the rest of the application code to the container
COPY . .

# Copy the environment file to the container
COPY .env /app/.env

EXPOSE 3000
# Specify the command to run the application
CMD ["npm", "start"]
#CMD ["node", "server.js"]
