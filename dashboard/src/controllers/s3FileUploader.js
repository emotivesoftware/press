import call from './call';

// Files above this go to S3 as a multipart upload. A single presigned POST
// cannot carry more than 5 GB, and one failed request would lose the whole file.
export const MULTIPART_THRESHOLD = 1024 * 1024 * 1024; // 1 GiB
const MIN_PART_SIZE = 100 * 1024 * 1024; // 100 MiB
const MAX_PARTS = 9000; // S3 allows 10,000; keep headroom
const CONCURRENT_PARTS = 4;
const PART_ATTEMPTS = 3;

export function planParts(size) {
	const partSize = Math.max(MIN_PART_SIZE, Math.ceil(size / MAX_PARTS));
	return { partSize, parts: Math.max(1, Math.ceil(size / partSize)) };
}

export default class S3FileUploader {
	constructor() {
		this.listeners = {};
	}

	on(event, handler) {
		this.listeners[event] = this.listeners[event] || [];
		this.listeners[event].push(handler);
	}

	trigger(event, data) {
		let handlers = this.listeners[event] || [];
		handlers.forEach(handler => {
			handler.call(this, data);
		});
	}

	upload(file, options) {
		if (file && file.size > MULTIPART_THRESHOLD) {
			return this.uploadMultipart(file);
		}
		return new Promise(async (resolve, reject) => {
			async function getUploadLink() {
				try {
					let response = await fetch(
						`/api/method/press.api.site.get_upload_link?file=${file.name}`
					);
					let data = await response.json();
					return data.message;
				} catch (e) {
					reject(e);
				}
			}
			const upload_link = await getUploadLink();
			const file_path = upload_link?.fields?.key;

			if (!file_path) {
				return;
			}

			let xhr = new XMLHttpRequest();
			xhr.upload.addEventListener('loadstart', () => {
				this.trigger('start');
			});
			xhr.upload.addEventListener('progress', e => {
				if (e.lengthComputable) {
					this.trigger('progress', {
						uploaded: e.loaded,
						total: e.total
					});
				}
			});
			xhr.upload.addEventListener('load', () => {
				this.trigger('finish');
			});
			xhr.addEventListener('error', () => {
				this.trigger('error');
				reject();
			});
			xhr.onreadystatechange = () => {
				if (xhr.readyState == XMLHttpRequest.DONE) {
					let error;
					if (xhr.status === 200 || xhr.status === 204) {
						let r = null;
						try {
							r = JSON.parse(xhr.responseText);
						} catch (e) {
							r = xhr.responseText;
						}
						let out =
							r.message ||
							call('press.api.site.uploaded_backup_info', {
								file: file.name,
								path: file_path,
								type: file.type,
								size: file.size
							});
						resolve(out || upload_link.fields.key);
					} else {
						// response from aws is in xml
						let xmlDoc = new DOMParser().parseFromString(
							xhr.responseText,
							'text/xml'
						);
						let code =
							xmlDoc.getElementsByTagName('Code')[0].childNodes[0].nodeValue;
						let message =
							xmlDoc.getElementsByTagName('Message')[0].childNodes[0].nodeValue;
						console.error(`${code}: ${message}`);
						error = xhr.responseText;
					}
					if (error && error.exc) {
						console.error(JSON.parse(error.exc)[0]);
					}
					reject(error);
				}
			};

			xhr.open('POST', upload_link.url, true);
			xhr.setRequestHeader('Accept', 'application/json');

			let form_data = new FormData();
			for (let key in upload_link.fields) {
				if (upload_link.fields.hasOwnProperty(key)) {
					form_data.append(key, upload_link.fields[key]);
				}
			}
			if (file) {
				form_data.append('file', file, file.name);
			}

			xhr.send(form_data);
		});
	}

	async uploadMultipart(file) {
		const { partSize, parts } = planParts(file.size);
		const response = await fetch(
			`/api/method/press.api.site.get_upload_link?file=${encodeURIComponent(
				file.name,
			)}&parts=${parts}`,
		);
		if (!response.ok) {
			this.trigger('error');
			throw await responseError(response);
		}
		const link = (await response.json()).message;
		if (!link || !link.UploadId || !link.signed_urls) {
			this.trigger('error');
			throw new Error('Could not start the upload');
		}
		const key = link.Key;
		const uploadId = link.UploadId;

		this.trigger('start');
		const loaded = new Array(parts).fill(0);
		const report = () =>
			this.trigger('progress', {
				uploaded: loaded.reduce((a, b) => a + b, 0),
				total: file.size,
			});

		const etags = new Array(parts);
		let next = 0;
		let failure = null;
		const worker = async () => {
			while (next < parts && !failure) {
				const index = next++;
				const start = index * partSize;
				const blob = file.slice(start, Math.min(start + partSize, file.size));
				try {
					etags[index] = await this.putPartWithRetry(
						link.signed_urls[index],
						blob,
						(bytes) => {
							loaded[index] = bytes;
							report();
						},
					);
				} catch (e) {
					failure = failure || e; // the other workers stop at their next part
				}
			}
		};

		// Wait for every worker, so no part is still in flight when we abort:
		// a part that lands after an abort can leave the upload behind on S3.
		await Promise.allSettled(
			Array.from({ length: Math.min(CONCURRENT_PARTS, parts) }, worker),
		);

		try {
			if (failure) throw failure;
			await call('press.api.site.multipart_exit', {
				file: key,
				id: uploadId,
				action: 'complete',
				parts: JSON.stringify(
					etags.map((ETag, i) => ({ ETag, PartNumber: i + 1 })),
				),
			});
		} catch (e) {
			this.trigger('error');
			try {
				await call('press.api.site.multipart_exit', {
					file: key,
					id: uploadId,
					action: 'abort',
				});
			} catch (abortError) {
				console.error('Could not abort the multipart upload', abortError);
			}
			throw e;
		}

		this.trigger('finish');
		return call('press.api.site.uploaded_backup_info', {
			file: file.name,
			path: key,
			type: file.type,
			size: file.size,
		});
	}

	async putPartWithRetry(url, blob, onProgress) {
		let lastError;
		for (let attempt = 1; attempt <= PART_ATTEMPTS; attempt++) {
			try {
				return await putPart(url, blob, onProgress);
			} catch (e) {
				lastError = e;
				onProgress(0);
				if (attempt < PART_ATTEMPTS) {
					await new Promise((r) => setTimeout(r, 2000 * attempt));
				}
			}
		}
		throw lastError;
	}
}

function putPart(url, blob, onProgress) {
	return new Promise((resolve, reject) => {
		const xhr = new XMLHttpRequest();
		xhr.upload.addEventListener('progress', (e) => {
			if (e.lengthComputable) onProgress(e.loaded);
		});
		xhr.addEventListener('error', () => reject(new Error('Network error')));
		xhr.addEventListener('abort', () => reject(new Error('Upload aborted')));
		xhr.onreadystatechange = () => {
			if (xhr.readyState !== XMLHttpRequest.DONE) return;
			// ETag is readable because the bucket's CORS rule exposes it
			const etag = xhr.getResponseHeader('ETag');
			if (xhr.status === 200 && etag) {
				onProgress(blob.size);
				resolve(etag);
			} else {
				reject(new Error(`Part upload failed: HTTP ${xhr.status}`));
			}
		};
		xhr.open('PUT', url, true);
		xhr.send(blob);
	});
}

async function responseError(response) {
	try {
		return await response.json();
	} catch (e) {
		return new Error(`HTTP ${response.status}`);
	}
}
