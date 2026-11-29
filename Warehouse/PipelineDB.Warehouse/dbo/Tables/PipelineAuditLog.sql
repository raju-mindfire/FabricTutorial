CREATE TABLE [dbo].[PipelineAuditLog] (
    [LogType]             VARCHAR (20)   NOT NULL,
    [PipelineName]        VARCHAR (200)  NULL,
    [PipelineRunId]       VARCHAR (100)  NOT NULL,
    [ParentPipelineName]  VARCHAR (200)  NULL,
    [ParentRunId]         VARCHAR (100)  NULL,
    [TriggerType]         VARCHAR (100)  NULL,
    [TriggerName]         VARCHAR (200)  NULL,
    [ControlId]           BIGINT         NULL,
    [SourceSystem]        VARCHAR (200)  NULL,
    [SourceSchema]        VARCHAR (200)  NULL,
    [SourceTable]         VARCHAR (200)  NULL,
    [TargetTable]         VARCHAR (200)  NULL,
    [LoadType]            VARCHAR (50)   NULL,
    [WatermarkColumn]     VARCHAR (200)  NULL,
    [WatermarkValue]      VARCHAR (100)  NULL,
    [FilterCondition]     VARCHAR (4000) NULL,
    [SourceQuery]         VARCHAR (8000) NULL,
    [ItemCount]           INT            NULL,
    [Status]              VARCHAR (20)   NOT NULL,
    [StartTimeUtc]        DATETIME2 (6)  NOT NULL,
    [EndTimeUtc]          DATETIME2 (6)  NULL,
    [DurationSeconds]     INT            NULL,
    [RowsRead]            BIGINT         NULL,
    [RowsCopied]          BIGINT         NULL,
    [RowsSkipped]         BIGINT         NULL,
    [DataReadBytes]       BIGINT         NULL,
    [DataWrittenBytes]    BIGINT         NULL,
    [CopyDurationSeconds] INT            NULL,
    [ErrorMessage]        VARCHAR (8000) NULL
);


GO