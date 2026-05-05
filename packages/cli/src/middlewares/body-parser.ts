import { GlobalConfig } from '@n8n/config';
import { Container } from '@n8n/di';
import type { Request, RequestHandler } from 'express';
import { parseIncomingMessage } from 'n8n-core';
import { jsonParse, sanitizeXmlName } from 'n8n-workflow';
import { parse as parseQueryString } from 'querystring';
import getRawBody from 'raw-body';
import { type Readable, pipeline } from 'stream';
import { Parser as XmlParser } from 'xml2js';
import { createGunzip, createInflate } from 'zlib';
import { parser as createJsonStreamParser } from 'stream-json';
import Asm from 'stream-json/Assembler';
import { promisify } from 'util';

import { UnprocessableRequestError } from '@/errors/response-errors/unprocessable.error';

const pipelineAsync = promisify(pipeline);

const xmlParser = new XmlParser({
	async: true,
	normalize: true,
	normalizeTags: true,
	explicitArray: false,
	tagNameProcessors: [sanitizeXmlName],
	attrNameProcessors: [sanitizeXmlName],
});

const globalConfig = Container.get(GlobalConfig);
const payloadSizeMax = globalConfig.endpoints.payloadSizeMax;

/**
 * Parse JSON using stream-json for memory efficiency with large payloads.
 * Streams the request body in chunks instead of loading the entire payload into memory.
 */
async function parseJsonStream(stream: Readable): Promise<unknown> {
	return new Promise((resolve, reject) => {
		const jsonParser = createJsonStreamParser();
		const asm = Asm.connectTo(jsonParser);

		asm.on('done', (asmResult: { current: unknown }) => {
			resolve(asmResult.current);
		});

		jsonParser.on('error', (error: Error) => {
			reject(new UnprocessableRequestError('Failed to parse request body', error.message));
		});

		stream.on('error', (error: Error) => {
			reject(error);
		});

		void pipelineAsync(stream, jsonParser).catch((error) => {
			reject(error);
		});
	});
}

/**
 * Create a size-limited stream that throws an error if the payload exceeds the limit.
 * This prevents memory exhaustion from large payloads.
 */
function createSizeLimitedStream(stream: Readable, limitBytes: number): Readable {
	let totalBytes = 0;

	const monitorStream = new (class extends Readable {
		constructor(private readonly source: Readable) {
			super({ objectMode: false });
		}

		_read() {
			this.source.resume();
		}
	})(stream);

	stream.on('data', (chunk: Buffer) => {
		totalBytes += chunk.length;
		if (totalBytes > limitBytes) {
			const error = new Error(`Payload too large. Maximum allowed is ${payloadSizeMax} MB`);
			(error as Error & { statusCode: number }).statusCode = 413;
			stream.emit('error', error);
			stream.destroy(error);
		}
		monitorStream.push(chunk);
	});

	stream.on('end', () => {
		monitorStream.push(null);
	});

	stream.on('error', (error) => {
		monitorStream.emit('error', error);
	});

	return monitorStream;
}

/**
 * Get the decompressed stream based on content-encoding header.
 */
function getDecodedStream(req: Request): { stream: Readable; contentLength?: string } {
	let stream: Readable = req;
	let contentLength: string | undefined;
	const contentEncoding = req.headers['content-encoding'];

	switch (contentEncoding) {
		case 'gzip':
			stream = req.pipe(createGunzip());
			break;
		case 'deflate':
			stream = req.pipe(createInflate());
			break;
		default:
			contentLength = req.headers['content-length'];
	}

	return { stream, contentLength };
}

export const rawBodyReader: RequestHandler = async (req, _res, next) => {
	parseIncomingMessage(req);

	req.readRawBody = async () => {
		if (!req.rawBody) {
			const { stream, contentLength } = getDecodedStream(req);
			const limitBytes = payloadSizeMax * 1024 * 1024;

			try {
				req.rawBody = await getRawBody(stream, {
					length: contentLength,
					limit: limitBytes,
				});
				req._body = true;
			} catch (error) {
				if ((error as Error & { statusCode?: number }).statusCode === 413) {
					throw new Error(`Payload too large. Maximum allowed is ${payloadSizeMax} MB`);
				}
				throw error;
			}
		}
	};

	next();
};

export const parseBody = async (req: Request) => {
	if (req.contentType?.startsWith('multipart/')) {
		return;
	}

	const { contentType, encoding } = req;

	if (contentType === 'application/json') {
		if (req.rawBody?.length) {
			try {
				req.body = jsonParse(req.rawBody.toString(encoding));
				return;
			} catch (error) {
				throw new UnprocessableRequestError(
					'Failed to parse request body',
					(error as Error).message,
				);
			}
		}

		const limitBytes = payloadSizeMax * 1024 * 1024;
		const { stream: decodedStream } = getDecodedStream(req);
		const limitedStream = createSizeLimitedStream(decodedStream, limitBytes);

		try {
			req.body = await parseJsonStream(limitedStream);
			req._body = true;
		} catch (error) {
			if ((error as Error & { statusCode?: number }).statusCode === 413) {
				throw error;
			}
			throw new UnprocessableRequestError('Failed to parse request body', (error as Error).message);
		}
	} else {
		await req.readRawBody();
		const { rawBody } = req;

		if (rawBody?.length) {
			try {
				if (contentType?.endsWith('/xml') || contentType?.endsWith('+xml')) {
					req.body = await xmlParser.parseStringPromise(rawBody.toString(encoding));
				} else if (contentType === 'application/x-www-form-urlencoded') {
					req.body = parseQueryString(rawBody.toString(encoding), undefined, undefined, {
						maxKeys: 1000,
					});
				} else if (contentType === 'text/plain') {
					req.body = rawBody.toString(encoding);
				}
			} catch (error) {
				throw new UnprocessableRequestError(
					'Failed to parse request body',
					(error as Error).message,
				);
			}
		}
	}
};

export const bodyParser: RequestHandler = async (req, _res, next) => {
	await parseBody(req);
	if (!req.body) req.body = {};
	next();
};
