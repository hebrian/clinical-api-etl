import axios from 'axios';
import { v4 as uuidv4 } from 'uuid';
import { DatabaseService } from './database.service';

// Map errors to 404 vs 502 cleanly for controller to handle
export class NotFoundError extends Error {}
export class UpstreamUnavailableError extends Error {}

export interface ETLJob {
  id: string;
  filename: string;
  studyId?: string;
  status: 'pending' | 'running' | 'completed' | 'failed';
  createdAt: Date;
  updatedAt: Date;
  completedAt?: Date;
  errorMessage?: string;
}

export interface ETLJobStatus {
  status: 'pending' | 'running' | 'completed' | 'failed';
  progress?: number;
  message?: string;
}

export class ETLService {
  private dbService: DatabaseService;
  private etlServiceUrl: string;

  constructor() {
    this.dbService = new DatabaseService();
    this.etlServiceUrl = process.env.ETL_SERVICE_URL || 'http://etl:8000';
  }

  /**
   * Submit new ETL job
   */
  async submitJob(filename: string, studyId?: string): Promise<ETLJob> {
    const jobId = uuidv4();
    
    // Create job record in database
    const job: ETLJob = {
      id: jobId,
      filename,
      studyId,
      status: 'pending',
      createdAt: new Date(),
      updatedAt: new Date()
    };

    await this.dbService.createETLJob(job);

    // Submit job to ETL service
    try {
      await axios.post(`${this.etlServiceUrl}/jobs`, {
        jobId,
        filename,
        studyId
      });

      // Update job status to running
      await this.dbService.updateETLJobStatus(jobId, 'running');
      job.status = 'running';
    } catch (error) {
      // Update job status to failed
      await this.dbService.updateETLJobStatus(jobId, 'failed', 'Failed to submit to ETL service');
      job.status = 'failed';
      job.errorMessage = 'Failed to submit to ETL service';
    }

    return job;
  }

  /**
   * Get ETL job by ID
   */
  async getJob(jobId: string): Promise<ETLJob | null> {
    return await this.dbService.getETLJob(jobId);
  }

  // TODO: CANDIDATE TO IMPLEMENT
  /**
   * Get ETL job status from ETL service
   */
  async getJobStatus(jobId: string): Promise<{ status: string; progress?: number; message?: string }> {
    // Implementation needed:
    // 1. Validate jobId exists in database
    const existingJob = await this.dbService.getETLJob(jobId);
    if (!existingJob) {
      throw new NotFoundError('Job not found');
    }

    // 2. Call ETL service to get real-time status
    const url = `${this.etlServiceUrl}/jobs/${jobId}/status`;
    try {
      // 3. Handle connection errors gracefully
      // Give ETL service 5 seconds to respond
      const response = await axios.get(url, { timeout: 5000 });

      // Extract relevant fields from response
      // ?? {} is a fallback in case response.data is undefined
      const { status, progress, message } = response.data ?? {};

      // 4. Return formatted status response
      const validStatuses = 
        status === 'pending' ||
        status === 'running' ||
        status === 'completed' ||
        status === 'failed'
          ? status
          : 'running'; // Default to running if unknown

      return { status: validStatuses, progress, message }
    } catch (error: any) {
      // Handle different error scenarios
      const httpStatus = error.response?.status;
      const code = error?.code;

      // ETL says job not found
      if (httpStatus === 404) {
        throw new NotFoundError(`Job ${jobId} not found in ETL service`);
      }
      
      // Connection issues or timeout
      if (code === 'ECONNABORTED' || code === 'ECONNREFUSED' || code === 'ENOTFOUND'
        || httpStatus >= 500 || !error?.response) {
          throw new UpstreamUnavailableError('ETL service is unavailable');
        }

      // For any other errors, throw generic error
      throw new Error('Failed to retrieve job status');
    }
  }
}
