'use strict';
const http = require('http');
var assert = require('assert');
const express= require('express');
const app = express();
const mustache = require('mustache');
const filesystem = require('fs');
require('dotenv').config()
const port = Number(process.argv[2]);
const hbase = require('hbase')
const { Kafka } = require('kafkajs');

const url = new URL(process.argv[3]);
console.log(url)
var hclient = hbase({
	host: url.hostname,
	path: url.pathname ?? "/",
	port: url.port,
	protocol: url.protocol.slice(0, -1),
	encoding: 'latin1'
});

// Kafka configuration for AWS MSK
const kafkaBroker = 'boot-public-byg.mpcs53014kafka.2siu49.c2.kafka.us-east-1.amazonaws.com:9196';
const kafka = new Kafka({
	clientId: 'cvojta-weather-app',
	brokers: [kafkaBroker],
	ssl: true,
	sasl: {
		mechanism: 'scram-sha-512',
		username: 'mpcs53014-2025',
		password: 'A3v4rd4@ujjw'
	}
});

const producer = kafka.producer();
let producerConnected = false;

// Connect to Kafka producer
async function connectKafka() {
	try {
		await producer.connect();
		producerConnected = true;
		console.log('Kafka producer connected');
	} catch (err) {
		console.error('Failed to connect Kafka producer:', err);
	}
}
connectKafka();

// Test HBase connection on startup
hclient.table('cvojta_weather_delays_by_route').row('ORDATL').get((error, value) => {
	if(error) {
		console.error('HBase connection error:', error);
	} else {
		console.info('HBase connection successful. Sample data:', value ? 'found' : 'not found');
	}
})

function counterToNumber(c) {
	return Number(Buffer.from(c, 'latin1').readBigInt64BE());
}

function rowToMap(row) {
	var stats = {}
	row.forEach(function (item) {
		stats[item['column']] = counterToNumber(item['$'])
	});
	return stats;
}

app.use(express.static('public'));

// Route delays query endpoint
app.get('/delays.html',function (req, res) {
    const route=req.query['origin'] + req.query['dest'];
    console.log('Querying route:', route);
	hclient.table('cvojta_weather_delays_by_route').row(route).get(function (err, cells) {
		if (err || !cells) {
			res.send('<html><body><h2>No data found for route ' + route + '</h2></body></html>');
			return;
		}
		const weatherInfo = rowToMap(cells);
		console.log(weatherInfo)
		function weather_delay(weather) {
			var flights = weatherInfo["delay:" + weather + "_flights"];
			var delays = weatherInfo["delay:" + weather + "_delays"];
			if(flights == 0 || !flights)
				return " - ";
			return (delays/flights).toFixed(1);
		}

		var template = filesystem.readFileSync("result.mustache").toString();
		var html = mustache.render(template,  {
			origin : req.query['origin'],
			dest : req.query['dest'],
			clear_dly : weather_delay("clear"),
			fog_dly : weather_delay("fog"),
			rain_dly : weather_delay("rain"),
			snow_dly : weather_delay("snow"),
			hail_dly : weather_delay("hail"),
			thunder_dly : weather_delay("thunder"),
			tornado_dly : weather_delay("tornado")
		});
		res.send(html);
	});
});

// Weather submission endpoint - sends to Kafka for speed layer
app.get('/weather.html', async function (req, res) {
	const weatherReport = {
		station: req.query['station'],
		fog: req.query['fog'] === '1',
		rain: req.query['rain'] === '1',
		snow: req.query['snow'] === '1',
		hail: req.query['hail'] === '1',
		thunder: req.query['thunder'] === '1',
		tornado: req.query['tornado'] === '1',
		timestamp: new Date().toISOString()
	};

	console.log('Weather report received:', weatherReport);

	if (!producerConnected) {
		res.send('<html><body><h2>Kafka not connected. Weather report not sent.</h2><pre>' + JSON.stringify(weatherReport, null, 2) + '</pre></body></html>');
		return;
	}

	try {
		await producer.send({
			topic: 'cvojta-weather-reports',
			messages: [
				{
					key: weatherReport.station,
					value: JSON.stringify(weatherReport)
				}
			]
		});
		console.log('Weather report sent to Kafka');
		res.send('<html><body><h2>Weather report submitted successfully!</h2><pre>' + JSON.stringify(weatherReport, null, 2) + '</pre><p>Sent to Kafka topic: cvojta-weather-reports</p></body></html>');
	} catch (err) {
		console.error('Error sending to Kafka:', err);
		res.send('<html><body><h2>Error sending weather report</h2><pre>' + err.message + '</pre></body></html>');
	}
});

app.listen(port);
console.log('Server running on port', port);
