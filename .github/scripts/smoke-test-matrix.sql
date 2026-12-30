/*
The commands CI runs against every non-deprecated script in the kit.

Seeded from Documentation/Development/Test in Azure.sql and extended to cover
the scripts that file does not reach. Kept separate from that file so CI can add
setup and teardown that a hand-run script should not carry (issue #4046,
decision 2B) -- if you add a parameter combination to one, consider the other.

FORMAT: every step starts with a line reading

    --#STEP: <label>

run-sql-server-smoke-tests.sh splits the file on those markers and runs each
step as its own sqlcmd batch, so a failure is attributed to one labelled step
and the remaining steps still run. That means each step must stand alone --
variables do not carry across steps.

Deliberately excluded:
  * sp_BlitzUpdate -- it replaces the kit's procedures mid-run, so every step
    after it would be exercising whatever it just downloaded rather than the
    code under test (issue #4046, decision 4).
*/

--#STEP: sp_Blitz restricted login honors skip guards
/* Grants happen after the runner installs the procedures. */
GRANT EXECUTE ON dbo.sp_Blitz TO FRKSmokeLimited;
GRANT EXECUTE ON dbo.sp_ineachdb TO FRKSmokeLimited;
EXECUTE AS LOGIN = 'FRKSmokeLimited';
BEGIN TRY
    IF ISNULL(IS_SRVROLEMEMBER(N'sysadmin'), 1) <> 0
       OR ISNULL(HAS_PERMS_BY_NAME(NULL, NULL, 'VIEW SERVER STATE'), 0) <> 1
        THROW 51000, 'Restricted-login test has the wrong server permissions.', 1;

    /* Prove the probes fail without guards: empty metadata is not a denial. */
    DECLARE @Probes TABLE(CheckID int PRIMARY KEY, Query nvarchar(max));
    INSERT @Probes VALUES
      (202,N'SELECT TOP (0) * FROM msdb.INFORMATION_SCHEMA.COLUMNS;'),
      (178,N'SELECT TOP (0) * FROM msdb.dbo.backupset;'),
      (105,N'SELECT TOP (0) * FROM master.sys.extended_procedures;'),
      (116,N'SELECT TOP (0) * FROM msdb.sys.all_columns;'),
      (191,N'SELECT TOP (0) * FROM sys.master_files;');
    DECLARE @ProbeID int, @Probe nvarchar(max);
    WHILE EXISTS (SELECT 1 FROM @Probes)
    BEGIN
        SELECT TOP (1) @ProbeID = CheckID, @Probe = Query FROM @Probes ORDER BY CheckID;
        BEGIN TRY
            EXEC sys.sp_executesql @Probe;
            THROW 51000, 'A restricted metadata probe unexpectedly succeeded.', 1;
        END TRY
        BEGIN CATCH
            IF ERROR_NUMBER() NOT IN (229, 916) THROW;
        END CATCH;
        DELETE @Probes WHERE CheckID = @ProbeID;
    END;

    EXEC dbo.sp_Blitz
         @CheckUserDatabaseObjects = 0,
         @CheckProcedureCache = 0,
         @CheckServerInfo = 1,
         @SkipChecksDatabase = 'FRKSmokeTest',
         @SkipChecksSchema = 'dbo',
         @SkipChecksTable = 'LimitedLoginChecksToSkip';
    REVERT;
END TRY
BEGIN CATCH
    REVERT;
    THROW;
END CATCH;

--#STEP: sp_Blitz default
EXEC dbo.sp_Blitz
     @SkipChecksDatabase = 'FRKSmokeTest',
     @SkipChecksSchema   = 'dbo',
     @SkipChecksTable    = 'BlitzChecksToSkip';

--#STEP: sp_Blitz full check
EXEC dbo.sp_Blitz
     @CheckUserDatabaseObjects = 1,
     @CheckServerInfo          = 1,
     @SkipChecksDatabase = 'FRKSmokeTest',
     @SkipChecksSchema   = 'dbo',
     @SkipChecksTable    = 'BlitzChecksToSkip';

--#STEP: sp_Blitz markdown output
EXEC dbo.sp_Blitz
     @OutputType = 'MARKDOWN',
     @SkipChecksDatabase = 'FRKSmokeTest',
     @SkipChecksSchema   = 'dbo',
     @SkipChecksTable    = 'BlitzChecksToSkip';

--#STEP: sp_Blitz count output
EXEC dbo.sp_Blitz
     @OutputType = 'COUNT',
     @SkipChecksDatabase = 'FRKSmokeTest',
     @SkipChecksSchema   = 'dbo',
     @SkipChecksTable    = 'BlitzChecksToSkip';

--#STEP: sp_Blitz to table
EXEC dbo.sp_Blitz
     @OutputDatabaseName = 'FRKSmokeTest',
     @OutputSchemaName   = 'dbo',
     @OutputTableName    = 'BlitzOutput',
     @SkipChecksDatabase = 'FRKSmokeTest',
     @SkipChecksSchema   = 'dbo',
     @SkipChecksTable    = 'BlitzChecksToSkip';

/*
Both @Check* flags together with table output and a skip list -- a combination
none of the other steps covers, and the one most likely to be run in anger.
*/
--#STEP: sp_Blitz full check to table with skip list
EXEC dbo.sp_Blitz
     @CheckUserDatabaseObjects = 1,
     @CheckServerInfo          = 1,
     @OutputDatabaseName       = 'FRKSmokeTest',
     @OutputSchemaName         = 'dbo',
     @OutputTableName          = 'BlitzFindings',
     @SkipChecksDatabase       = 'FRKSmokeTest',
     @SkipChecksSchema         = 'dbo',
     @SkipChecksTable          = 'BlitzChecksToSkip';

/* Reads the rows back out, so that renaming or dropping CheckID, DatabaseName
   or Finding fails this step. Those columns are what anything consuming a
   persisted sp_Blitz result set depends on, and writing the table proves only
   that it was created, not that it is still shaped the way callers expect. */
SELECT CONVERT(VARCHAR(10), CheckID)
       + '|' + ISNULL(DatabaseName, '(server)')
       + '|' + ISNULL(Finding, '')
FROM FRKSmokeTest.dbo.BlitzFindings
ORDER BY CheckID, DatabaseName, Finding;

--#STEP: sp_BlitzCache all sort orders
EXEC dbo.sp_BlitzCache @SortOrder = 'all';

--#STEP: sp_BlitzCache expert mode
EXEC dbo.sp_BlitzCache @ExpertMode = 1;

--#STEP: sp_BlitzCache to table
EXEC dbo.sp_BlitzCache
     @OutputDatabaseName = 'FRKSmokeTest',
     @OutputSchemaName   = 'dbo',
     @OutputTableName    = 'BlitzCache';

--#STEP: sp_BlitzCache reserved global names in a case-sensitive database
/* This runner owns a disposable SQL Server. A separate database makes the
   procedure's comparisons case-sensitive even when master/tempdb are not. */
IF DB_ID(N'FRKReservedNameTest') IS NOT NULL
    THROW 51000, 'Reserved-name fixture database already exists.', 1;
EXEC(N'CREATE DATABASE FRKReservedNameTest COLLATE Latin1_General_100_CS_AS;');
BEGIN TRY
    DECLARE @Definition nvarchar(max) = OBJECT_DEFINITION(OBJECT_ID(N'dbo.sp_BlitzCache'));
    SET @Definition = REPLACE(@Definition, N'ALTER PROCEDURE dbo.sp_BlitzCache', N'CREATE PROCEDURE dbo.sp_BlitzCache');
    EXEC FRKReservedNameTest.sys.sp_executesql @Definition;

    DECLARE @Names TABLE (Name sysname COLLATE Latin1_General_100_BIN2, SortOrder varchar(50), Qualified bit);
    INSERT @Names VALUES
        (N'##BlitzCacheProcs', 'cpu', 0),
        (N'##BlitzCacheResults', 'cpu', 0),
        (N'##blitzcacheprocs', 'duplicate', 0),
        (N'##BLITZCACHERESULTS', 'query hash', 0),
        (N'##BlitzCachéProcs', 'cpu', 0),
        (N'##ＢlitzCacheResults', 'cpu', 0),
        (N'##BlitzCacheProcs', 'cpu', 1),
        (N'##BlitzCacheResults', 'cpu', 1);
    DECLARE @Name sysname, @Sort varchar(50), @Qualified bit,
            @OutputDB sysname, @OutputSchema sysname;
    WHILE EXISTS (SELECT 1 FROM @Names)
    BEGIN
        SELECT TOP (1) @Name = Name, @Sort = SortOrder, @Qualified = Qualified FROM @Names;
        SELECT @OutputDB = CASE WHEN @Qualified = 1 THEN N'FRKReservedNameTest' END,
               @OutputSchema = CASE WHEN @Qualified = 1 THEN N'dbo' END;
        BEGIN TRY
            EXEC FRKReservedNameTest.dbo.sp_BlitzCache
                 @Top = 1, @SortOrder = @Sort, @OutputTableName = @Name,
                 @OutputDatabaseName = @OutputDB, @OutputSchemaName = @OutputSchema;
            THROW 51000, 'Reserved global name was accepted.', 1;
        END TRY
        BEGIN CATCH
            IF ERROR_NUMBER() <> 50000 OR ERROR_MESSAGE() NOT LIKE 'OutputTableName is a reserved name%'
                THROW;
        END CATCH;
        DELETE @Names WHERE Name = @Name AND SortOrder = @Sort AND Qualified = @Qualified;
    END;
    DROP DATABASE FRKReservedNameTest;
END TRY
BEGIN CATCH
    DROP DATABASE FRKReservedNameTest;
    THROW;
END CATCH;

--#STEP: sp_BlitzCache ordinary global output still works
IF OBJECT_ID(N'tempdb..##FRKCacheOutput') IS NOT NULL
    THROW 51000, 'Global-output fixture already exists.', 1;
BEGIN TRY
    EXEC FRKSmokeTest.sys.sp_executesql N'SELECT SUM(CONVERT(bigint, a.Id)) FROM dbo.Users a CROSS JOIN dbo.Users b;';
    EXEC dbo.sp_BlitzCache @Top = 5, @DatabaseName = N'FRKSmokeTest',
         @MinimumExecutionCount = 0, @OutputTableName = N'##FRKCacheOutput';
    IF OBJECT_ID(N'tempdb..##FRKCacheOutput') IS NULL
       OR COL_LENGTH(N'tempdb..##FRKCacheOutput', N'QueryText') IS NULL
        THROW 51000, 'Global cache output is missing or has the wrong schema.', 1;
    IF (SELECT COUNT(*) FROM ##FRKCacheOutput) < 1
        THROW 51000, 'Global cache output is unexpectedly empty.', 1;
    DROP TABLE ##FRKCacheOutput;
END TRY
BEGIN CATCH
    DROP TABLE IF EXISTS ##FRKCacheOutput;
    THROW;
END CATCH;
--#STEP: sp_BlitzCache rejects unsupported filters before reanalysis
/* Populate real results in this session so @Reanalyze cannot silently fall
   back to a fresh collection. */
EXEC dbo.sp_BlitzCache @Top = 1;
IF OBJECT_ID(N'tempdb..##BlitzCacheResults') IS NULL
    THROW 51000, 'Reanalysis fixture was not created.', 1;
DECLARE @Cases TABLE (SortOrder varchar(50), QueryFilter varchar(10));
INSERT @Cases
SELECT s.SortOrder, f.QueryFilter
FROM (VALUES ('memory grant'), ('avg memory grant'), ('unused grant'), ('duplicate')) s(SortOrder)
CROSS JOIN (VALUES ('procedures'), ('functions')) f(QueryFilter);
INSERT @Cases VALUES ('spills', 'functions'), ('avg spills', 'functions'),
    ('average memory grants', 'procedures'), ('duplicates', 'functions'),
    ('query hash, average memory grants', 'procedures');
DECLARE @Sort varchar(50), @Filter varchar(10), @Reanalyze bit;
BEGIN TRY
    WHILE EXISTS (SELECT 1 FROM @Cases)
    BEGIN
        SELECT TOP (1) @Sort = SortOrder, @Filter = QueryFilter FROM @Cases;
        SET @Reanalyze = 0;
        WHILE @Reanalyze IS NOT NULL
        BEGIN
            BEGIN TRY
                EXEC dbo.sp_BlitzCache @Top = 1, @SortOrder = @Sort,
                     @QueryFilter = @Filter, @Reanalyze = @Reanalyze;
                THROW 51000, 'Unsupported sort/filter combination was accepted.', 1;
            END TRY
            BEGIN CATCH
                IF ERROR_NUMBER() <> 50000 OR
                   (ERROR_MESSAGE() NOT LIKE 'This sort order requires statement statistics.%'
                    AND ERROR_MESSAGE() NOT LIKE 'Function statistics do not support sorting by spills.%')
                    THROW;
            END CATCH;
            SET @Reanalyze = CASE WHEN @Reanalyze = 0 THEN 1 END;
        END;
        DELETE @Cases WHERE SortOrder = @Sort AND QueryFilter = @Filter;
    END;
    DROP TABLE ##BlitzCacheResults;
END TRY
BEGIN CATCH
    DROP TABLE IF EXISTS ##BlitzCacheResults;
    THROW;
END CATCH;

--#STEP: sp_BlitzCache supported filters and query-hash aliases
EXEC dbo.sp_BlitzCache @Top = 1, @QueryFilter = 'procedures', @SortOrder = 'cpu';
EXEC dbo.sp_BlitzCache @Top = 1, @QueryFilter = 'functions', @SortOrder = 'cpu';
EXEC dbo.sp_BlitzCache @Top = 1, @QueryFilter = 'procedures', @SortOrder = 'spills';
EXEC dbo.sp_BlitzCache @Top = 1, @QueryFilter = 'statements', @SortOrder = 'average memory grants';
EXEC dbo.sp_BlitzCache @Top = 1, @QueryFilter = 'statements', @SortOrder = 'query hash, average reads';
EXEC dbo.sp_BlitzCache @Top = 1, @QueryFilter = 'statements', @SortOrder = 'query hash';

--#STEP: sp_BlitzCache filtered to database
EXEC dbo.sp_BlitzCache @DatabaseName = 'FRKSmokeTest';

--#STEP: sp_BlitzFirst 5 seconds expert mode
EXEC dbo.sp_BlitzFirst @Seconds = 5, @ExpertMode = 1;

--#STEP: sp_BlitzFirst since startup
EXEC dbo.sp_BlitzFirst @SinceStartup = 1;

--#STEP: sp_BlitzFirst to tables
EXEC dbo.sp_BlitzFirst
     @OutputDatabaseName         = 'FRKSmokeTest',
     @OutputSchemaName           = 'dbo',
     @OutputTableName            = 'BlitzFirst',
     @OutputTableNameFileStats   = 'BlitzFirst_FileStats',
     @OutputTableNamePerfmonStats= 'BlitzFirst_PerfmonStats',
     @OutputTableNameWaitStats   = 'BlitzFirst_WaitStats',
     @OutputTableNameBlitzCache  = 'BlitzCache',
     @OutputTableNameBlitzWho    = 'BlitzWho';

--#STEP: sp_BlitzIndex mode 0
EXEC dbo.sp_BlitzIndex @DatabaseName = 'FRKSmokeTest', @Mode = 0;

--#STEP: sp_BlitzIndex mode 1
EXEC dbo.sp_BlitzIndex @DatabaseName = 'FRKSmokeTest', @Mode = 1;

--#STEP: sp_BlitzIndex mode 2
EXEC dbo.sp_BlitzIndex @DatabaseName = 'FRKSmokeTest', @Mode = 2;

--#STEP: sp_BlitzIndex mode 3
EXEC dbo.sp_BlitzIndex @DatabaseName = 'FRKSmokeTest', @Mode = 3;

--#STEP: sp_BlitzIndex mode 4
EXEC dbo.sp_BlitzIndex @DatabaseName = 'FRKSmokeTest', @Mode = 4;

--#STEP: sp_BlitzIndex single table
EXEC dbo.sp_BlitzIndex @DatabaseName = 'FRKSmokeTest', @TableName = 'Users';

--#STEP: sp_BlitzIndex single-table foreign key coverage
USE FRKSmokeTest;
BEGIN TRANSACTION;
CREATE TABLE dbo.FKCoverageParentSingle (Id int NOT NULL PRIMARY KEY);
CREATE TABLE dbo.FKCoverageParentComposite (
    ColB int NOT NULL,
    ColC int NOT NULL,
    PRIMARY KEY (ColB, ColC)
);
CREATE TABLE dbo.FKCoverageChild (
    [Col%_雪] int NOT NULL REFERENCES dbo.FKCoverageParentSingle (Id),
    ColB int NOT NULL,
    ColC int NOT NULL,
    OtherCol int NOT NULL,
    FOREIGN KEY (ColB, ColC) REFERENCES dbo.FKCoverageParentComposite (ColB, ColC)
);
CREATE INDEX IX_FKSingle ON dbo.FKCoverageChild ([Col%_雪]);
CREATE INDEX IX_FKComposite ON dbo.FKCoverageChild (ColB, ColC, OtherCol);
CREATE INDEX IX_FKReversed ON dbo.FKCoverageChild (ColC, ColB);
CREATE INDEX IX_FKIncluded ON dbo.FKCoverageChild (ColB) INCLUDE (ColC);
CREATE INDEX IX_FKNonLeading ON dbo.FKCoverageChild (OtherCol, ColB, ColC);
CREATE INDEX IX_FKFiltered ON dbo.FKCoverageChild (ColB, ColC) WHERE ColB > 0;
CREATE INDEX IX_FKDisabled ON dbo.FKCoverageChild (ColB, ColC);
ALTER INDEX IX_FKDisabled ON dbo.FKCoverageChild DISABLE;

EXEC master.dbo.sp_BlitzIndex @DatabaseName = N'FRKSmokeTest', @TableName = N'FKCoverageChild',
    @SkipStatistics = 1;
ROLLBACK TRANSACTION;

--#STEP: sp_BlitzIndex wide columnstore table
/* Only a table with a lot of columns can hit the expression services limit. */
USE FRKSmokeTest;
BEGIN TRANSACTION;
DECLARE @Columns nvarchar(max) = N'';
SELECT TOP (600) @Columns += N', c' + CAST(ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS nvarchar(10)) + N' int'
FROM sys.all_columns;
EXEC (N'CREATE TABLE dbo.WideColumnstore (Id int NOT NULL' + @Columns + N');');
INSERT dbo.WideColumnstore (Id) VALUES (1);
CREATE CLUSTERED COLUMNSTORE INDEX CCI_WideColumnstore ON dbo.WideColumnstore;

EXEC master.dbo.sp_BlitzIndex @DatabaseName = N'FRKSmokeTest', @TableName = N'WideColumnstore',
    @ShowColumnstoreOnly = 1;
ROLLBACK TRANSACTION;

--#STEP: sp_BlitzIndex all databases
EXEC dbo.sp_BlitzIndex @GetAllDatabases = 1, @Mode = 0;

--#STEP: sp_BlitzIndex to table
EXEC dbo.sp_BlitzIndex
     @DatabaseName       = 'FRKSmokeTest',
     @Mode               = 0,
     @OutputDatabaseName = 'FRKSmokeTest',
     @OutputSchemaName   = 'dbo',
     @OutputTableName    = 'BlitzIndex';

--#STEP: sp_BlitzLock default
EXEC dbo.sp_BlitzLock;

--#STEP: sp_BlitzLock to table
EXEC dbo.sp_BlitzLock
     @OutputDatabaseName = 'FRKSmokeTest',
     @OutputSchemaName   = 'dbo',
     @OutputTableName    = 'BlitzLock';

--#STEP: sp_BlitzWho expert mode
EXEC dbo.sp_BlitzWho @ExpertMode = 1;

--#STEP: sp_BlitzWho normal mode
EXEC dbo.sp_BlitzWho @ExpertMode = 0;

--#STEP: sp_BlitzWho to table
EXEC dbo.sp_BlitzWho
     @OutputDatabaseName = 'FRKSmokeTest',
     @OutputSchemaName   = 'dbo',
     @OutputTableName    = 'BlitzWho_Results';

--#STEP: sp_BlitzBackups default
EXEC dbo.sp_BlitzBackups;

--#STEP: sp_BlitzBackups restore speeds
EXEC dbo.sp_BlitzBackups
     @HoursBack             = 168,
     @RestoreSpeedFullMBps  = 100,
     @RestoreSpeedDiffMBps  = 100,
     @RestoreSpeedLogMBps   = 100;

/* Depends on the sp_BlitzFirst logging step above having created its tables. */
--#STEP: sp_BlitzAnalysis default
EXEC dbo.sp_BlitzAnalysis @OutputDatabaseName = 'FRKSmokeTest', @OutputSchemaName = 'dbo';

--#STEP: sp_BlitzAnalysis filtered to database
EXEC dbo.sp_BlitzAnalysis
     @OutputDatabaseName = 'FRKSmokeTest',
     @OutputSchemaName   = 'dbo',
     @Databasename       = 'FRKSmokeTest';

--#STEP: sp_ineachdb simple command
EXEC dbo.sp_ineachdb @command = N'SELECT DB_NAME() AS CurrentDatabase;';

--#STEP: sp_ineachdb user databases only
EXEC dbo.sp_ineachdb @command = N'SELECT COUNT(*) AS TableCount FROM sys.tables;', @user_only = 1;

--#STEP: sp_ineachdb three part name rewrite
EXEC dbo.sp_ineachdb @command = N'SELECT TOP (1) name FROM [?].sys.tables;', @user_only = 1;

--#STEP: sp_kill report only
EXEC dbo.sp_kill @ExecuteKills = 'N';

--#STEP: sp_kill order by duration
EXEC dbo.sp_kill @ExecuteKills = 'N', @OrderBy = 'duration';

--#STEP: sp_kill executing flag with no matching session
EXEC dbo.sp_kill @ExecuteKills = 'Y', @AppName = 'NoSuchApp-FRKSmokeTest';

--#STEP: sp_kill kills a dedicated session
DECLARE @Token uniqueidentifier = '$(KillVictimToken)', @VictimSpid int,
        @LoginTime datetime, @Attempts int = 0;
/* Wait for registration, checking session identity as well as the reusable SPID. */
WHILE @VictimSpid IS NULL AND @Attempts < 30
BEGIN
    SELECT @VictimSpid = v.SessionId, @LoginTime = v.LoginTime
    FROM FRKSmokeTest.dbo.KillVictim AS v
    JOIN sys.dm_exec_sessions AS s
      ON s.session_id = v.SessionId AND s.login_time = v.LoginTime
    WHERE v.Token = @Token
      AND s.is_user_process = 1 AND s.session_id <> @@SPID;
    IF @VictimSpid IS NULL WAITFOR DELAY '00:00:01';
    SET @Attempts += 1;
END;
IF @VictimSpid IS NULL
    THROW 51000, 'The dedicated sp_kill victim did not become ready.', 1;

/* Initialize an empty log to use its schema for the returned rows. */
EXEC dbo.sp_kill @ExecuteKills = 'N', @AppName = 'NoSuchApp-FRKSmokeTest',
    @LogOnlyRecommendationsOrKills = 1, @OutputDatabaseName = N'FRKSmokeTest',
    @OutputSchemaName = N'dbo', @OutputTableName = N'SpKillPreviewLog';

/* UNION ALL keeps SELECT INTO from copying the log table's IDENTITY property. */
SELECT TOP (0) * INTO #SpKillPreview FROM FRKSmokeTest.dbo.SpKillPreviewLog
UNION ALL
SELECT TOP (0) * FROM FRKSmokeTest.dbo.SpKillPreviewLog;

INSERT INTO #SpKillPreview
EXEC dbo.sp_kill @ExecuteKills = 'N', @SPID = @VictimSpid,
    @LogOnlyRecommendationsOrKills = 1, @OutputDatabaseName = N'FRKSmokeTest',
    @OutputSchemaName = N'dbo', @OutputTableName = N'SpKillPreviewLog';

IF (SELECT COUNT(*) FROM #SpKillPreview) <> 1
    OR NOT EXISTS (SELECT 1 FROM #SpKillPreview WHERE session_id = @VictimSpid)
    THROW 51000, 'sp_kill filtered preview did not return only the dedicated SPID.', 1;

IF (SELECT COUNT(*) FROM FRKSmokeTest.dbo.SpKillPreviewLog) <> 1
    OR NOT EXISTS (SELECT 1 FROM FRKSmokeTest.dbo.SpKillPreviewLog
                   WHERE session_id = @VictimSpid AND ParametersUsed LIKE N'%@LogOnlyRecommendationsOrKills = 1%')
    THROW 51000, 'sp_kill filtered preview did not log only the dedicated SPID with the filter recorded.', 1;

TRUNCATE TABLE #SpKillPreview;
INSERT INTO #SpKillPreview
EXEC dbo.sp_kill @ExecuteKills = 'N', @AppName = 'NoSuchApp-FRKSmokeTest',
    @LogOnlyRecommendationsOrKills = 1, @OutputDatabaseName = N'FRKSmokeTest',
    @OutputSchemaName = N'dbo', @OutputTableName = N'SpKillPreviewLog';

IF EXISTS (SELECT 1 FROM #SpKillPreview)
    OR (SELECT COUNT(*) FROM FRKSmokeTest.dbo.SpKillPreviewLog) <> 1
    THROW 51000, 'sp_kill filtered preview with no matches returned or logged rows.', 1;

EXEC dbo.sp_kill @ExecuteKills = 'Y', @SPID = @VictimSpid;

SET @Attempts = 0;
WHILE EXISTS (SELECT 1 FROM sys.dm_exec_sessions
              WHERE session_id = @VictimSpid AND login_time = @LoginTime)
      AND @Attempts < 10
BEGIN
    WAITFOR DELAY '00:00:01';
    SET @Attempts += 1;
END;
IF EXISTS (SELECT 1 FROM sys.dm_exec_sessions
           WHERE session_id = @VictimSpid AND login_time = @LoginTime)
    THROW 51000, 'sp_kill returned without terminating the dedicated victim.', 1;

--#STEP: sp_DatabaseRestore help
EXEC dbo.sp_DatabaseRestore @Help = 1;

--#STEP: sp_DatabaseRestore path lists and printed commands over 4,000 characters
/* Run by run_long_restore_step, which also executes the script printed between the two markers. */
IF DB_ID(N'FRKLongPathSource') IS NOT NULL OR DB_ID(N'FRKLongPathRestored') IS NOT NULL
    THROW 51000, 'Long path fixture already exists.', 1;
DECLARE @Root nvarchar(512) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath')),
        @Separator nchar(1), @Folder nvarchar(512), @Paths nvarchar(max) = N'', @Backup nvarchar(max) = N'', @Stripe int = 1, @Rejected bit = 0;
SET @Separator = CASE WHEN CHARINDEX(N'/', @Root) > 0 THEN N'/' ELSE N'\' END;
IF RIGHT(@Root, 1) <> @Separator SET @Root += @Separator;
SET @Root += N'FRKLongPath_' + REPLACE(CONVERT(nvarchar(36), NEWID()), N'-', N'') + REPLICATE(N'x', 120);
CREATE DATABASE FRKLongPathSource;
EXEC FRKLongPathSource.sys.sp_executesql N'CREATE TABLE dbo.Proof(Id int PRIMARY KEY); INSERT dbo.Proof VALUES(1);';
WHILE @Stripe <= 40
BEGIN
    SET @Folder = @Root + RIGHT(N'0' + CONVERT(nvarchar(2), @Stripe), 2) + @Separator;
    EXEC master.dbo.xp_create_subdir @Folder;
    SET @Paths += CASE WHEN @Stripe > 1 THEN N',' ELSE N'' END + @Folder;
    SET @Backup += CASE WHEN @Stripe > 1 THEN N',' ELSE N'' END + N'DISK=''' + @Folder
        + N'FRKLongPathSource_FULL_20260101_000000_' + CONVERT(nvarchar(2), @Stripe) + N'.bak''';
    SET @Stripe += 1;
END;
IF LEN(@Paths) <= 4000 THROW 51000, 'The path list is not long enough to test truncation.', 1;
SET @Backup = N'BACKUP DATABASE FRKLongPathSource TO ' + @Backup + N' WITH INIT;';
EXEC(@Backup);

EXEC dbo.sp_DatabaseRestore @Database=N'FRKLongPathSource', @RestoreDatabaseName=N'FRKLongPathRestored',
    @BackupPathFull=@Paths, @SimpleFolderEnumeration=1, @RunRecovery=1;
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name=N'FRKLongPathRestored' AND state_desc=N'ONLINE')
    THROW 51000, 'A path list over 4,000 characters was not restored.', 1;
DROP DATABASE FRKLongPathRestored;

/* The error for a missing database includes the path list, which RAISERROR can't take as nvarchar(max). */
BEGIN TRY
    EXEC dbo.sp_DatabaseRestore @Database=N'FRKNoSuchDatabase', @BackupPathFull=@Paths, @SimpleFolderEnumeration=1, @Execute='N';
END TRY
BEGIN CATCH
    IF ERROR_MESSAGE() NOT LIKE N'No backups for "FRKNoSuchDatabase" found in%' THROW;
    SET @Rejected = 1;
END CATCH;
IF @Rejected = 0 THROW 51000, 'A long path list without matching backups was accepted.', 1;

PRINT 'FRK_PRINTED_SCRIPT_BEGIN';
EXEC dbo.sp_DatabaseRestore @Database=N'FRKLongPathSource', @RestoreDatabaseName=N'FRKLongPathRestored',
    @BackupPathFull=@Paths, @SimpleFolderEnumeration=1, @RunRecovery=1, @Execute='N';
PRINT 'FRK_PRINTED_SCRIPT_END';

--#STEP: sp_DatabaseRestore multiple log directories and empty-directory rejection
/* Real full/log backups; names and files are owned by this disposable CI test. */
IF DB_ID(N'FRKMultiLogSource') IS NOT NULL OR DB_ID(N'FRKMultiLogRestored') IS NOT NULL
    THROW 51000, 'Restore fixture already exists.', 1;
DECLARE @Root nvarchar(512) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath')),
        @Separator nchar(1), @Full nvarchar(512), @LogA nvarchar(512), @LogB nvarchar(512),
        @Empty nvarchar(512), @Missing nvarchar(512), @File nvarchar(512), @Paths nvarchar(max), @DeleteBefore datetime = DATEADD(day,1,GETDATE());
SET @Separator = CASE WHEN CHARINDEX(N'/', @Root) > 0 THEN N'/' ELSE N'\' END;
IF RIGHT(@Root, 1) <> @Separator SET @Root += @Separator;
SET @Root += N'FRKMultiLog_' + REPLACE(CONVERT(nvarchar(36), NEWID()), N'-', N'');
EXEC master.dbo.xp_create_subdir @Root;
SET @Full = @Root + @Separator + N'full' + @Separator;
SET @LogA = @Root + @Separator + N'logA' + @Separator;
SET @LogB = @Root + @Separator + N'logB' + @Separator;
SET @Empty = @Root + @Separator + N'logEmpty' + @Separator;
SET @Missing = @Root + @Separator + N'logMissing' + @Separator;
EXEC master.dbo.xp_create_subdir @Full;
EXEC master.dbo.xp_create_subdir @LogA;
EXEC master.dbo.xp_create_subdir @LogB;
EXEC master.dbo.xp_create_subdir @Empty;
BEGIN TRY
    EXEC(N'CREATE DATABASE FRKMultiLogSource;');
    ALTER DATABASE FRKMultiLogSource SET RECOVERY FULL;
    EXEC FRKMultiLogSource.sys.sp_executesql N'CREATE TABLE dbo.Proof(Id int PRIMARY KEY); INSERT dbo.Proof VALUES(1);';
    SET @File = @Full + N'FRKMultiLogSource_FULL_20260101_000000.bak';
    BACKUP DATABASE FRKMultiLogSource TO DISK = @File WITH INIT;
    INSERT FRKMultiLogSource.dbo.Proof VALUES(2);
    SET @File = @LogA + N'FRKMultiLogSource_LOG_20260101_000100.trn';
    BACKUP LOG FRKMultiLogSource TO DISK = @File WITH INIT;
    INSERT FRKMultiLogSource.dbo.Proof VALUES(3);
    SET @File = @LogB + N'FRKMultiLogSource_LOG_20260101_000200.trn';
    BACKUP LOG FRKMultiLogSource TO DISK = @File WITH INIT;

    EXEC dbo.sp_DatabaseRestore @Database=N'FRKMultiLogSource', @RestoreDatabaseName=N'FRKMultiLogRestored',
        @BackupPathFull=@Full, @BackupPathLog=@LogA, @SimpleFolderEnumeration=1, @RunRecovery=1;
    IF (SELECT COUNT(*) FROM FRKMultiLogRestored.dbo.Proof) <> 2
        THROW 51000, 'Single directory did not restore exactly the first log.', 1;
    DROP DATABASE FRKMultiLogRestored;
    SET @Paths = @LogA + N',' + @LogB;
    EXEC dbo.sp_DatabaseRestore @Database=N'FRKMultiLogSource', @RestoreDatabaseName=N'FRKMultiLogRestored',
        @BackupPathFull=@Full, @BackupPathLog=@Paths, @SimpleFolderEnumeration=1, @RunRecovery=1;
    IF (SELECT COUNT(*) FROM FRKMultiLogRestored.dbo.Proof) <> 3
        THROW 51000, 'Multiple directories did not restore both logs.', 1;
    DROP DATABASE FRKMultiLogRestored;

    DECLARE @BadPath nvarchar(512) = @Empty, @Rejected bit;
    WHILE @BadPath IS NOT NULL
    BEGIN
        SET @Rejected = 0;
        SET @Paths = @LogA + N',' + @BadPath;
        BEGIN TRY
            EXEC dbo.sp_DatabaseRestore @Database=N'FRKMultiLogSource', @RestoreDatabaseName=N'FRKMultiLogRestored',
                @BackupPathFull=@Full, @BackupPathLog=@Paths, @SimpleFolderEnumeration=1, @RunRecovery=1;
        END TRY
        BEGIN CATCH
            IF ERROR_NUMBER() <> 50000 OR ERROR_MESSAGE() NOT LIKE N'(LOG) No files were returned%'
                OR CHARINDEX(@BadPath, ERROR_MESSAGE()) = 0 THROW;
            SET @Rejected = 1;
        END CATCH;
        IF @Rejected = 0 THROW 51000, 'An empty or missing later log directory was silently accepted.', 1;
        IF EXISTS (SELECT 1 FROM sys.databases WHERE name=N'FRKMultiLogRestored' AND state_desc<>N'RESTORING')
            THROW 51000, 'The incomplete restore was recovered.', 1;
        IF DB_ID(N'FRKMultiLogRestored') IS NOT NULL DROP DATABASE FRKMultiLogRestored;
        SET @BadPath = CASE WHEN @BadPath = @Empty THEN @Missing ELSE NULL END;
    END;
    INSERT FRKMultiLogSource.dbo.Proof VALUES(4);
    DECLARE @Stripe2 nvarchar(512) = @LogB + N'FRKMultiLogSource_LOG_20260101_000300_2.trn';
    SET @File = @LogA + N'FRKMultiLogSource_LOG_20260101_000300_1.trn';
    BACKUP LOG FRKMultiLogSource TO DISK = @File, DISK = @Stripe2 WITH INIT;
    SET @Paths = @LogA + N',' + @LogB;
    EXEC dbo.sp_DatabaseRestore @Database=N'FRKMultiLogSource', @RestoreDatabaseName=N'FRKMultiLogRestored',
        @BackupPathFull=@Full, @BackupPathLog=@Paths, @SimpleFolderEnumeration=1, @RunRecovery=1;
    IF (SELECT COUNT(*) FROM FRKMultiLogRestored.dbo.Proof) <> 4
        THROW 51000, 'The log striped across two directories was not restored.', 1;
    DROP DATABASE FRKMultiLogRestored;

    DROP DATABASE FRKMultiLogSource;
    /* xp_delete_file removes only backup files in these unique owned directories. */
    EXEC master.dbo.xp_delete_file 0, @Full, N'bak', @DeleteBefore;
    EXEC master.dbo.xp_delete_file 0, @LogA, N'trn', @DeleteBefore;
    EXEC master.dbo.xp_delete_file 0, @LogB, N'trn', @DeleteBefore;
END TRY
BEGIN CATCH
    IF DB_ID(N'FRKMultiLogRestored') IS NOT NULL DROP DATABASE FRKMultiLogRestored;
    IF DB_ID(N'FRKMultiLogSource') IS NOT NULL DROP DATABASE FRKMultiLogSource;
    EXEC master.dbo.xp_delete_file 0, @Full, N'bak', @DeleteBefore;
    EXEC master.dbo.xp_delete_file 0, @LogA, N'trn', @DeleteBefore;
    EXEC master.dbo.xp_delete_file 0, @LogB, N'trn', @DeleteBefore;
    THROW;
END CATCH;
PRINT 'PASS: single/multiple log directories and empty/missing later paths';

--#STEP: sp_DatabaseRestore stops when the full restore fails (#4474)
/* Not in a TRY block: that would end the procedure at the first RESTORE error and hide the bug, which was
   carrying on after the error and dropping the existing database. So expect error messages in this step's output. */
IF DB_ID(N'FRKFailSource') IS NOT NULL OR DB_ID(N'FRKFailTarget') IS NOT NULL
    THROW 51000, 'Failed restore fixture already exists.', 1;
CREATE TABLE #Fixture(Folder nvarchar(512), BadFolder nvarchar(512), RestoreError int);
DECLARE @Root nvarchar(512) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath')), @Separator nchar(1), @File nvarchar(512);
SET @Separator = CASE WHEN CHARINDEX(N'/', @Root) > 0 THEN N'/' ELSE N'\' END;
IF RIGHT(@Root, 1) <> @Separator SET @Root += @Separator;
SET @Root += N'FRKFail_' + REPLACE(CONVERT(nvarchar(36), NEWID()), N'-', N'') + @Separator;
EXEC master.dbo.xp_create_subdir @Root;
CREATE DATABASE FRKFailSource;
CREATE DATABASE FRKFailTarget;
EXEC FRKFailTarget.sys.sp_executesql N'CREATE TABLE dbo.Keep(Id int);';
SET @File = @Root + N'FRK_FRKFailSource_FULL_20260101_020000.bak';
BACKUP DATABASE FRKFailSource TO DISK = @File WITH INIT;
/* A folder "inside" the backup file can't exist, so the restore has to fail. SQL Server on Linux creates folders that are only missing. */
INSERT #Fixture(Folder, BadFolder) VALUES(@Root, @File + @Separator);
GO
:On Error ignore
DECLARE @Folder nvarchar(512), @BadFolder nvarchar(512);
SELECT @Folder = Folder, @BadFolder = BadFolder FROM #Fixture;
EXEC dbo.sp_DatabaseRestore @Database=N'FRKFailSource', @RestoreDatabaseName=N'FRKFailTarget', @BackupPathFull=@Folder,
    @MoveDataDrive=@BadFolder, @MoveLogDrive=@BadFolder, @SimpleFolderEnumeration=1, @RunRecovery=1, @TestRestore=1;
UPDATE #Fixture SET RestoreError = @@ERROR;
GO
:On Error exit
DECLARE @Survived bit = CASE WHEN OBJECT_ID(N'FRKFailTarget.dbo.Keep') IS NULL THEN 0 ELSE 1 END,
        @Folder nvarchar(512) = (SELECT Folder FROM #Fixture), @DeleteBefore datetime = DATEADD(day, 1, GETDATE());
IF DB_ID(N'FRKFailTarget') IS NOT NULL DROP DATABASE FRKFailTarget;
DROP DATABASE FRKFailSource;
EXEC master.dbo.xp_delete_file 0, @Folder, N'bak', @DeleteBefore;
IF @Survived = 0 THROW 51000, 'A failed full restore dropped or replaced the existing database.', 1;
IF NOT EXISTS (SELECT 1 FROM #Fixture WHERE RestoreError = 50000)
    THROW 51000, 'A failed full restore did not end with the procedure''s own error.', 1;

--#STEP: sp_DatabaseRestore regressions (#4475 to #4486)
/* Each case records its failure and the rest still run. #4474 is the step above, and #4484 (long path lists) has its own step. */
IF EXISTS (SELECT 1 FROM sys.databases WHERE name LIKE N'FRKReg%') OR EXISTS (SELECT 1 FROM sys.server_principals WHERE name LIKE N'FRKReg%')
    THROW 51000, 'Restore regression fixture already exists.', 1;
CREATE TABLE #Failures(Id int IDENTITY, Failure nvarchar(1000));
CREATE TABLE #Folders(Name nvarchar(20), Path nvarchar(512));
CREATE TABLE #LogsSkipped(Files int);
GO
CREATE PROCEDURE #DropDatabase @Name sysname AS
IF DB_ID(@Name) IS NOT NULL
BEGIN
    DECLARE @Sql nvarchar(400) = N'DROP DATABASE ' + QUOTENAME(@Name) + N';';
    EXEC(@Sql);
END;
GO
DECLARE @Root nvarchar(512) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath')), @Separator nchar(1),
        @File nvarchar(512), @File2 nvarchar(512), @Paths nvarchar(1100), @Sql nvarchar(max), @Definition nvarchar(max), @Actual nvarchar(1000),
        @Full nvarchar(512), @Log nvarchar(512), @Shared nvarchar(512), @Mix nvarchar(512), @Diff nvarchar(512), @Stripe nvarchar(512),
        @StripeDiff nvarchar(512), @Undo nvarchar(512), @Skip nvarchar(512), @Log1 nvarchar(512), @Log2 nvarchar(512), @DeleteBefore datetime = DATEADD(day, 1, GETDATE());
SET @Separator = CASE WHEN CHARINDEX(N'/', @Root) > 0 THEN N'/' ELSE N'\' END;
IF RIGHT(@Root, 1) <> @Separator SET @Root += @Separator;
SET @Root += N'FRKReg_' + REPLACE(CONVERT(nvarchar(36), NEWID()), N'-', N'') + @Separator;
INSERT #Folders SELECT v.Name, @Root + v.Name + @Separator
FROM (VALUES(N'full'),(N'log'),(N'shared'),(N'mix'),(N'diff'),(N'stripe'),(N'stripediff'),(N'undo'),(N'skip'),(N'log1'),(N'log2')) AS v(Name);
SET @Sql = N'';
SELECT @Sql += N'EXEC master.dbo.xp_create_subdir N''' + REPLACE(Path, N'''', N'''''') + N''';' FROM #Folders;
EXEC(@Sql);
SELECT @Full = MAX(CASE Name WHEN N'full' THEN Path END), @Log = MAX(CASE Name WHEN N'log' THEN Path END), @Shared = MAX(CASE Name WHEN N'shared' THEN Path END),
       @Mix = MAX(CASE Name WHEN N'mix' THEN Path END), @Diff = MAX(CASE Name WHEN N'diff' THEN Path END), @Stripe = MAX(CASE Name WHEN N'stripe' THEN Path END),
       @StripeDiff = MAX(CASE Name WHEN N'stripediff' THEN Path END), @Undo = MAX(CASE Name WHEN N'undo' THEN Path END), @Skip = MAX(CASE Name WHEN N'skip' THEN Path END),
       @Log1 = MAX(CASE Name WHEN N'log1' THEN Path END), @Log2 = MAX(CASE Name WHEN N'log2' THEN Path END)
FROM #Folders;

BEGIN TRY
    /* Source backups. dbo.Proof's row count says which backups were restored. */
    CREATE DATABASE FRKRegSource;
    ALTER DATABASE FRKRegSource SET RECOVERY FULL;
    SET @Sql = N'CREATE LOGIN [FRKReg a]]b] WITH PASSWORD=''' + CONVERT(nvarchar(36), NEWID()) + N''', CHECK_POLICY=OFF;
        CREATE LOGIN [FRKRegPlain] WITH PASSWORD=''' + CONVERT(nvarchar(36), NEWID()) + N''', CHECK_POLICY=OFF;';
    EXEC(@Sql);
    EXEC FRKRegSource.sys.sp_executesql N'CREATE USER [FRKReg a]]b] FOR LOGIN [FRKReg a]]b]; CREATE USER FRKRegPlain FOR LOGIN FRKRegPlain;
        CREATE TABLE dbo.Proof(Id int PRIMARY KEY); INSERT dbo.Proof VALUES(1);';
    SET @File = @Mix + N'ZOLD_FRKRegSource_FULL_20250101_010000.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File WITH INIT, COPY_ONLY;
    SET @File = @Full + N'FRK_FRKRegSource_FULL_20260101_020000.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File WITH INIT;
    INSERT FRKRegSource.dbo.Proof VALUES(2);
    SET @File = @Log + N'FRK_FRKRegSource_LOG_20260101_030000.trn';
    SET @File2 = @Shared + N'FRK_FRKRegSource_LOG_20260101_030000.trn';
    BACKUP LOG FRKRegSource TO DISK = @File MIRROR TO DISK = @File2 WITH INIT, FORMAT;
    SET @File = @Mix + N'ANEW_FRKRegSource_FULL_20260101_033000.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File WITH INIT, COPY_ONLY;
    INSERT FRKRegSource.dbo.Proof VALUES(3);
    SET @File = @Diff + N'ZOLD_FRKRegSource_DIFF_20260101_040000.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File WITH INIT, DIFFERENTIAL;
    INSERT FRKRegSource.dbo.Proof VALUES(4);
    SET @File = @Diff + N'ANEW_FRKRegSource_DIFF_20260101_050000.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File WITH INIT, DIFFERENTIAL;
    SET @File = @Stripe + N'FRK_FRKRegSource_FULL_20260102_010000_1.bak';
    SET @File2 = @Stripe + N'FRK_FRKRegSource_FULL_20260102_010000_2.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File, DISK = @File2 WITH INIT;
    INSERT FRKRegSource.dbo.Proof VALUES(5);
    SET @File = @StripeDiff + N'FRK_FRKRegSource_DIFF_20260102_020000_1.bak';
    SET @File2 = @StripeDiff + N'FRK_FRKRegSource_DIFF_20260102_020000_2.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File, DISK = @File2 WITH INIT, DIFFERENTIAL;
    SET @File = @Skip + N'FRK_FRKRegSource_FULL_20260103_010000.bak';
    BACKUP DATABASE FRKRegSource TO DISK = @File WITH INIT;
    INSERT FRKRegSource.dbo.Proof VALUES(6);
    SET @File = @Log1 + N'FRK_FRKRegSource_LOG_20260103_020000_1.trn';
    SET @File2 = @Log2 + N'FRK_FRKRegSource_LOG_20260103_020000_2.trn';
    BACKUP LOG FRKRegSource TO DISK = @File, DISK = @File2 WITH INIT;
    /* Another database's files in the shared log folder: a log from the same second, and something that isn't a .trn. */
    CREATE DATABASE FRKRegOther;
    ALTER DATABASE FRKRegOther SET RECOVERY FULL;
    SET @File = @Shared + N'readme.txt';
    BACKUP DATABASE FRKRegOther TO DISK = @File WITH INIT;
    SET @File = @Shared + N'FRK_FRKRegOther_LOG_20260101_030000.trn';
    BACKUP LOG FRKRegOther TO DISK = @File WITH INIT;
    /* An existing database that has to survive calls with bad parameters. */
    CREATE DATABASE FRKRegKeep;
    EXEC FRKRegKeep.sys.sp_executesql N'CREATE TABLE dbo.Keep(Id int);';

    /* Bad parameters: the right error, before the existing database is dropped or restored over. */
    DECLARE @Issue nvarchar(10), @Parameters nvarchar(400), @Expected nvarchar(200);
    DECLARE Rejections CURSOR LOCAL STATIC FOR
    SELECT v.Issue, v.Parameters, v.Expected FROM (VALUES
        (N'#4475', N'@Database=N''FRKRegSource'', @ExistingDBAction=3, @StopAt=N''2026-06-01 0100''', N'@StopAt parameter is incorrect%'),
        (N'#4475', N'@Database=N''FRKRegSource'', @ExistingDBAction=3, @StopAt=N''20261341010000''', N'@StopAt is not a valid datetime%'),
        (N'#4476', N'@Database=N''FRKRegSource'', @ExistingDBAction=3, @MaxTransferSize=6400', N'@MaxTransferSize has to be a multiple of 65536%'),
        (N'#4476', N'@Database=N''FRKRegSource'', @ExistingDBAction=3, @MaxTransferSize=8388608', N'@MaxTransferSize can not be greater than 4194304%'),
        (N'#4476', N'@Database=N''FRKRegSource'', @ExistingDBAction=3, @BlockSize=1000', N'Supported values for @BlockSize%'),
        (N'#4482', N'@Database=N''FRKRegMissing'', @ExistingDBAction=3', N'No backups for "FRKRegMissing" found in%'),
        (N'#4483', N'@Database=N''FRKRegSource'', @ExistingDBAction=3, @ContinueLogs=1', N'@ExistingDBAction = 3 %')
    ) AS v(Issue, Parameters, Expected);
    OPEN Rejections;
    FETCH NEXT FROM Rejections INTO @Issue, @Parameters, @Expected;
    WHILE @@FETCH_STATUS = 0
    BEGIN
        SET @Actual = N'(no error)';
        SET @Sql = N'EXEC dbo.sp_DatabaseRestore ' + @Parameters + N', @RestoreDatabaseName=N''FRKRegKeep'', @BackupPathFull=@Full,
            @BackupPathLog=@Log, @SimpleFolderEnumeration=1, @RunRecovery=1;';
        BEGIN TRY
            EXEC sys.sp_executesql @Sql, N'@Full nvarchar(512), @Log nvarchar(512)', @Full, @Log;
        END TRY
        BEGIN CATCH
            SET @Actual = ERROR_MESSAGE();
        END CATCH;
        IF @Actual NOT LIKE @Expected
            INSERT #Failures VALUES(@Issue + N' ' + @Parameters + N' returned: ' + LEFT(@Actual, 300));
        /* CASE, because OBJECT_ID raises an error for a database left in the middle of a restore */
        IF CASE WHEN DATABASEPROPERTYEX(N'FRKRegKeep', 'Status') = N'ONLINE' THEN OBJECT_ID(N'FRKRegKeep.dbo.Keep') END IS NULL
        BEGIN
            INSERT #Failures VALUES(@Issue + N' ' + @Parameters + N' lost the existing database.');
            EXEC #DropDatabase N'FRKRegKeep';
            CREATE DATABASE FRKRegKeep;
            EXEC FRKRegKeep.sys.sp_executesql N'CREATE TABLE dbo.Keep(Id int);';
        END;
        FETCH NEXT FROM Rejections INTO @Issue, @Parameters, @Expected;
    END;

    BEGIN TRY /* #4477: @RestoreDiff = 1 without a differential path still restores the logs */
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Full, @BackupPathLog=@Log,
            @SimpleFolderEnumeration=1, @RestoreDiff=1, @RunRecovery=1;
        IF (SELECT COUNT(*) FROM FRKRegTarget.dbo.Proof) <> 2 THROW 51000, 'the log backup was not restored.', 1;
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4477 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;
    EXEC #DropDatabase N'FRKRegTarget';

    BEGIN TRY /* #4478: other files in the log folder are ignored */
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Full, @BackupPathLog=@Shared,
            @SimpleFolderEnumeration=1, @RunRecovery=1;
        IF (SELECT COUNT(*) FROM FRKRegTarget.dbo.Proof) <> 2 THROW 51000, 'the log backup in the shared folder was not restored.', 1;
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4478 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;
    EXEC #DropDatabase N'FRKRegTarget';

    BEGIN TRY /* #4479: the newest full wins, even when an older one sorts later by name */
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Mix,
            @SimpleFolderEnumeration=1, @RunRecovery=1;
        IF (SELECT COUNT(*) FROM FRKRegTarget.dbo.Proof) <> 2 THROW 51000, 'an older full backup was restored.', 1;
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4479 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;
    EXEC #DropDatabase N'FRKRegTarget';

    BEGIN TRY /* #4479: same for differentials */
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Full, @BackupPathDiff=@Diff,
            @SimpleFolderEnumeration=1, @RestoreDiff=1, @RunRecovery=1;
        IF (SELECT COUNT(*) FROM FRKRegTarget.dbo.Proof) <> 4 THROW 51000, 'an older differential backup was restored.', 1;
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4479 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;
    EXEC #DropDatabase N'FRKRegTarget';

    BEGIN TRY /* #4480: standby mode with a striped full, then with a striped full and differential */
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Stripe,
            @SimpleFolderEnumeration=1, @StandbyMode=1, @StandbyUndoPath=@Undo;
        IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name=N'FRKRegTarget' AND is_in_standby=1) THROW 51000, 'the striped full is not in standby.', 1;
        EXEC #DropDatabase N'FRKRegTarget';
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Stripe, @BackupPathDiff=@StripeDiff,
            @SimpleFolderEnumeration=1, @RestoreDiff=1, @StandbyMode=1, @StandbyUndoPath=@Undo;
        IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name=N'FRKRegTarget' AND is_in_standby=1) THROW 51000, 'the striped differential is not in standby.', 1;
        IF (SELECT COUNT(*) FROM FRKRegTarget.dbo.Proof) <> 5 THROW 51000, 'the striped differential was not restored.', 1;
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4480 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;
    EXEC #DropDatabase N'FRKRegTarget';

    BEGIN TRY /* #4481: installed in a database whose name needs quoting */
        SELECT @Definition = REPLACE(definition, N'ALTER PROCEDURE', N'CREATE PROCEDURE') FROM sys.sql_modules WHERE object_id = OBJECT_ID(N'dbo.sp_DatabaseRestore');
        CREATE DATABASE [FRKReg-Tools ]]雪];
        EXEC [FRKReg-Tools ]]雪].sys.sp_executesql N'CREATE PROCEDURE dbo.CommandExecute AS RETURN 0;';
        EXEC [FRKReg-Tools ]]雪].sys.sp_executesql @Definition;
        EXEC [FRKReg-Tools ]]雪].dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Full,
            @SimpleFolderEnumeration=1, @Execute='N';
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4481 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;

    BEGIN TRY /* #4485: @SkipBackupsAlreadyInMsdb works with more than one log path. A copy of the procedure records what it skipped. */
        SET @Paths = @Log1 + N',' + @Log2;
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Skip, @BackupPathLog=@Paths,
            @SimpleFolderEnumeration=1;
        INSERT FRKRegSource.dbo.Proof VALUES(7);
        SET @File = @Log1 + N'FRK_FRKRegSource_LOG_20260103_030000_1.trn';
        SET @File2 = @Log2 + N'FRK_FRKRegSource_LOG_20260103_030000_2.trn';
        BACKUP LOG FRKRegSource TO DISK = @File, DISK = @File2 WITH INIT;
        IF CHARINDEX(N'SET @LogsSkipped = @@ROWCOUNT;', @Definition) = 0 THROW 51000, 'cannot find where the procedure counts skipped logs.', 1;
        SET @Sql = REPLACE(REPLACE(@Definition, N'SET @LogsSkipped = @@ROWCOUNT;', N'SET @LogsSkipped = @@ROWCOUNT; INSERT #LogsSkipped VALUES(@LogsSkipped);'),
            N'CREATE PROCEDURE', N'ALTER PROCEDURE');
        EXEC [FRKReg-Tools ]]雪].sys.sp_executesql @Sql;
        EXEC [FRKReg-Tools ]]雪].dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathLog=@Paths,
            @SimpleFolderEnumeration=1, @ContinueLogs=1, @SkipBackupsAlreadyInMsdb=1, @Execute='N';
        IF NOT EXISTS (SELECT 1 FROM #LogsSkipped WHERE Files = 2) THROW 51000, 'the two restored log files were not skipped.', 1;
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathLog=@Paths,
            @SimpleFolderEnumeration=1, @ContinueLogs=1, @SkipBackupsAlreadyInMsdb=1, @RunRecovery=1;
        IF (SELECT COUNT(*) FROM FRKRegTarget.dbo.Proof) <> 7 THROW 51000, 'the new log backup was not restored.', 1;
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4485 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;
    EXEC #DropDatabase N'FRKRegTarget';

    BEGIN TRY /* #4486: orphaned users, one with a right bracket in its name, get their login's sid */
        SET @Sql = N'DROP LOGIN [FRKReg a]]b]; DROP LOGIN FRKRegPlain;
            CREATE LOGIN [FRKReg a]]b] WITH PASSWORD=''' + CONVERT(nvarchar(36), NEWID()) + N''', CHECK_POLICY=OFF;
            CREATE LOGIN [FRKRegPlain] WITH PASSWORD=''' + CONVERT(nvarchar(36), NEWID()) + N''', CHECK_POLICY=OFF;';
        EXEC(@Sql);
        IF EXISTS (SELECT 1 FROM FRKRegSource.sys.database_principals u JOIN sys.server_principals l ON l.sid = u.sid WHERE l.name LIKE N'FRKReg%')
            THROW 51000, 'fixture users are not orphaned.', 1;
        EXEC dbo.sp_DatabaseRestore @Database=N'FRKRegSource', @RestoreDatabaseName=N'FRKRegTarget', @BackupPathFull=@Full,
            @SimpleFolderEnumeration=1, @RunRecovery=1, @FixOrphanUsers=1;
        IF (SELECT COUNT(*) FROM FRKRegTarget.sys.database_principals u JOIN sys.server_principals l
            ON l.sid = u.sid AND l.name = u.name COLLATE DATABASE_DEFAULT WHERE l.name LIKE N'FRKReg%') <> 2
            THROW 51000, 'orphaned users were not matched to their logins.', 1;
    END TRY
    BEGIN CATCH INSERT #Failures VALUES(N'#4486 ' + LEFT(ERROR_MESSAGE(), 500)); END CATCH;
END TRY
BEGIN CATCH
    INSERT #Failures VALUES(N'Fixture: ' + LEFT(ERROR_MESSAGE(), 500));
END CATCH;

EXEC #DropDatabase N'FRKRegTarget';
EXEC #DropDatabase N'FRKRegKeep';
EXEC #DropDatabase N'FRKRegOther';
EXEC #DropDatabase N'FRKRegSource';
EXEC #DropDatabase N'FRKReg-Tools ]雪';
IF SUSER_ID(N'FRKReg a]b') IS NOT NULL DROP LOGIN [FRKReg a]]b];
IF SUSER_ID(N'FRKRegPlain') IS NOT NULL DROP LOGIN FRKRegPlain;
SET @Sql = N'';
SELECT @Sql += N'EXEC master.dbo.xp_delete_file 0, N''' + REPLACE(Path, N'''', N'''''') + N''', N''' + e.Extension + N''', @DeleteBefore;'
FROM #Folders CROSS JOIN (VALUES(N'bak'),(N'trn'),(N'txt')) AS e(Extension);
EXEC sys.sp_executesql @Sql, N'@DeleteBefore datetime', @DeleteBefore;

/* One error per failure, because sqlcmd cuts long messages. */
DECLARE @Id int = 1, @Failure nvarchar(1000);
WHILE @Id <= (SELECT MAX(Id) FROM #Failures)
BEGIN
    SELECT @Failure = Failure FROM #Failures WHERE Id = @Id;
    RAISERROR(N'%s', 16, 1, @Failure);
    SET @Id += 1;
END;

--#STEP: sp_BlitzPlanCompare help
EXEC dbo.sp_BlitzPlanCompare @Help = 1;

/*
Runs a uniquely marked query in FRKSmokeTest's own context, then finds that plan
by its marker AND by the plan's dbid. The dbid filter matters: this outer batch
runs in master and its text also contains the marker, so without it the lookup
can pick up the master-context plan and sp_BlitzPlanCompare's @DatabaseName
filter then fails to match it.

If the plan cannot be found the step fails loudly rather than skipping quietly --
a comparison that silently never runs is worse than no step at all.
*/
--#STEP: sp_BlitzPlanCompare against a cached plan
EXEC FRKSmokeTest.sys.sp_executesql
     N'SELECT /* FRKPlanCompareMarker */ COUNT_BIG(*) AS MarkedCount
       FROM dbo.Users AS u
       JOIN dbo.Posts AS p ON p.OwnerUserId = u.Id
       WHERE u.Reputation > 10;';

DECLARE @QueryPlanHash BINARY(8);

SELECT TOP (1) @QueryPlanHash = qs.query_plan_hash
FROM sys.dm_exec_query_stats AS qs
CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) AS st
CROSS APPLY sys.dm_exec_plan_attributes(qs.plan_handle) AS pa
WHERE st.text LIKE N'%FRKPlanCompareMarker%'
  AND pa.attribute = 'dbid'
  AND CONVERT(INT, pa.value) = DB_ID('FRKSmokeTest')
ORDER BY qs.creation_time DESC;

IF @QueryPlanHash IS NULL
    RAISERROR('Seeded marker query was not found in the plan cache; sp_BlitzPlanCompare was not exercised.', 16, 1);

EXEC dbo.sp_BlitzPlanCompare @QueryPlanHash = @QueryPlanHash, @DatabaseName = 'FRKSmokeTest';

--#STEP: sp_BlitzFirst multi-server deltas and in-place upgrades
IF DB_ID(N'FRKDeltaSmoke') IS NOT NULL THROW 51000,'Delta fixture already exists.',1;
EXEC(N'CREATE DATABASE FRKDeltaSmoke;');
GO
EXEC master.dbo.sp_BlitzFirst @Seconds=1,@OutputDatabaseName=N'FRKDeltaSmoke',@OutputSchemaName=N'dbo',@OutputTableNameFileStats=N'Files',@OutputTableNamePerfmonStats=N'Perfmon',@OutputTableNameWaitStats=N'Waits';
GO
USE FRKDeltaSmoke;

DELETE dbo.Files; DELETE dbo.Perfmon; DELETE dbo.Waits;
CREATE TABLE dbo.Expected(ServerName nvarchar(128),CheckDate datetimeoffset,CounterValue bigint,ElapsedSeconds int);
DECLARE @Base datetimeoffset=DATEADD(hour,-1,SYSDATETIMEOFFSET()),
 @ServerA nvarchar(128)=N'FRKDeltaA_'+CONVERT(nvarchar(36),NEWID()),
 @ServerB nvarchar(128)=N'FRKDeltaB_'+CONVERT(nvarchar(36),NEWID());
INSERT dbo.Expected VALUES
(@ServerA,DATEADD(minute,0,@Base),1000,NULL),
(@ServerA,DATEADD(minute,5,@Base),2000,300),
(@ServerA,DATEADD(minute,10,@Base),3000,300),
(@ServerB,DATEADD(minute,0,@Base),4000,NULL),
(@ServerB,DATEADD(minute,5,@Base),5000,300),
(@ServerB,DATEADD(minute,12,@Base),6000,420);
INSERT dbo.Files(ServerName,CheckDate,DatabaseID,FileID,num_of_reads,num_of_writes,io_stall_read_ms,io_stall_write_ms,bytes_read,bytes_written)
SELECT ServerName,CheckDate,1,1,CounterValue,CounterValue,CounterValue,CounterValue,CounterValue,CounterValue FROM dbo.Expected;
INSERT dbo.Perfmon(ServerName,CheckDate,object_name,counter_name,instance_name,cntr_type,cntr_value)
SELECT ServerName,CheckDate,N'Object',N'Counter',N'Instance',272696576,CounterValue FROM dbo.Expected;
INSERT dbo.Waits(ServerName,CheckDate,wait_type,wait_time_ms,signal_wait_time_ms,waiting_tasks_count)
SELECT ServerName,CheckDate,N'LCK_M_X',CounterValue,0,CounterValue FROM dbo.Expected;
CREATE USER CodexDeltaReader WITHOUT LOGIN;
GRANT SELECT ON dbo.Files_Deltas TO CodexDeltaReader;
GRANT SELECT ON dbo.Perfmon_Deltas TO CodexDeltaReader;
GRANT SELECT ON dbo.Waits_Deltas TO CodexDeltaReader;
SELECT object_id,name INTO dbo.OriginalViewIds FROM sys.views WHERE name IN('Files_Deltas','Perfmon_Deltas','Waits_Deltas');

DELETE d FROM dbo.Files d WHERE NOT EXISTS(SELECT 1 FROM dbo.Expected e WHERE e.ServerName=d.ServerName);
DELETE d FROM dbo.Perfmon d WHERE NOT EXISTS(SELECT 1 FROM dbo.Expected e WHERE e.ServerName=d.ServerName);
DELETE d FROM dbo.Waits d WHERE NOT EXISTS(SELECT 1 FROM dbo.Expected e WHERE e.ServerName=d.ServerName);
IF (SELECT COUNT(*) FROM dbo.Files_Deltas)<>4 OR (SELECT COUNT(*) FROM dbo.Perfmon_Deltas)<>4 OR (SELECT COUNT(*) FROM dbo.Waits_Deltas)<>4 THROW 51000,'Incorrect view row counts',1;
IF EXISTS(
    SELECT 1 FROM (SELECT ServerName,CheckDate FROM dbo.Expected WHERE ElapsedSeconds IS NOT NULL) e
    FULL OUTER JOIN (SELECT ServerName,CheckDate,COUNT(*) AS Copies FROM dbo.Files_Deltas GROUP BY ServerName,CheckDate) d
    ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate
    WHERE e.ServerName IS NULL OR d.ServerName IS NULL OR d.Copies<>1)
    THROW 51000,'Missing, extra, or duplicate Files delta key.',1;
IF EXISTS(
    SELECT 1 FROM (SELECT ServerName,CheckDate FROM dbo.Expected WHERE ElapsedSeconds IS NOT NULL) e
    FULL OUTER JOIN (SELECT ServerName,CheckDate,COUNT(*) AS Copies FROM dbo.Perfmon_Deltas GROUP BY ServerName,CheckDate) d
    ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate
    WHERE e.ServerName IS NULL OR d.ServerName IS NULL OR d.Copies<>1)
    THROW 51000,'Missing, extra, or duplicate Perfmon delta key.',1;
IF EXISTS(
    SELECT 1 FROM (SELECT ServerName,CheckDate FROM dbo.Expected WHERE ElapsedSeconds IS NOT NULL) e
    FULL OUTER JOIN (SELECT ServerName,CheckDate,COUNT(*) AS Copies FROM dbo.Waits_Deltas GROUP BY ServerName,CheckDate) d
    ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate
    WHERE e.ServerName IS NULL OR d.ServerName IS NULL OR d.Copies<>1)
    THROW 51000,'Missing, extra, or duplicate Waits delta key.',1;
IF EXISTS(SELECT 1 FROM dbo.Files_Deltas d JOIN dbo.Expected e ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate WHERE d.num_of_reads IS NULL OR d.num_of_reads<>1000 OR d.ElapsedSeconds IS NULL OR d.ElapsedSeconds<>e.ElapsedSeconds OR e.ElapsedSeconds IS NULL) THROW 51000,'Incorrect file delta',1;
IF EXISTS(SELECT 1 FROM dbo.Perfmon_Deltas d JOIN dbo.Expected e ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate WHERE d.cntr_delta IS NULL OR d.cntr_delta<>1000 OR d.ElapsedSeconds IS NULL OR d.ElapsedSeconds<>e.ElapsedSeconds OR e.ElapsedSeconds IS NULL) THROW 51000,'Incorrect perfmon delta',1;
IF EXISTS(SELECT 1 FROM dbo.Waits_Deltas d JOIN dbo.Expected e ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate WHERE d.wait_time_ms_delta IS NULL OR d.wait_time_ms_delta<>1000 OR d.ElapsedSeconds IS NULL OR d.ElapsedSeconds<>e.ElapsedSeconds OR e.ElapsedSeconds IS NULL) THROW 51000,'Incorrect wait delta',1;
IF EXISTS(SELECT 1 FROM dbo.OriginalViewIds i LEFT JOIN sys.views v ON i.object_id=v.object_id AND i.name=v.name WHERE v.object_id IS NULL) THROW 51000,'View object ID changed',1;
IF (SELECT COUNT(*) FROM sys.database_permissions WHERE grantee_principal_id=DATABASE_PRINCIPAL_ID('CodexDeltaReader') AND permission_name='SELECT')<>3 THROW 51000,'View permissions lost',1;
PRINT 'SERVER DELTAS AND UPGRADE PASS';

GO
ALTER VIEW dbo.Files_Deltas AS SELECT CAST(1 AS int) AS JoinKey, CAST(1 AS int) AS FRK_ServerScopedDeltas_v1;
GO
ALTER VIEW dbo.Perfmon_Deltas AS SELECT CAST(1 AS int) AS JoinKey, CAST(1 AS int) AS FRK_ServerScopedDeltas_v1;
GO
ALTER VIEW dbo.Waits_Deltas AS SELECT CAST(1 AS int) AS JoinKey, CAST(1 AS int) AS FRK_ServerScopedDeltas_v1;
GO
/* A bare identifier is deliberately present to reproduce the old collision.
   The complete comment marker must be absent before the migration call. */
IF EXISTS(SELECT 1 FROM sys.sql_modules WHERE object_id IN
    (OBJECT_ID(N'dbo.Files_Deltas'),OBJECT_ID(N'dbo.Perfmon_Deltas'),OBJECT_ID(N'dbo.Waits_Deltas'))
    AND CHARINDEX(N'/* FRK_ServerScopedDeltas_v1 */',definition)>0)
    THROW 51000,'Legacy fixture unexpectedly contains the complete migration marker.',1;
GO
EXEC master.dbo.sp_BlitzFirst @Seconds=1,@OutputDatabaseName=N'FRKDeltaSmoke',@OutputSchemaName=N'dbo',@OutputTableNameFileStats=N'Files',@OutputTableNamePerfmonStats=N'Perfmon',@OutputTableNameWaitStats=N'Waits';
GO

DELETE d FROM dbo.Files d WHERE NOT EXISTS(SELECT 1 FROM dbo.Expected e WHERE e.ServerName=d.ServerName);
DELETE d FROM dbo.Perfmon d WHERE NOT EXISTS(SELECT 1 FROM dbo.Expected e WHERE e.ServerName=d.ServerName);
DELETE d FROM dbo.Waits d WHERE NOT EXISTS(SELECT 1 FROM dbo.Expected e WHERE e.ServerName=d.ServerName);
IF (SELECT COUNT(*) FROM dbo.Files_Deltas)<>4 OR (SELECT COUNT(*) FROM dbo.Perfmon_Deltas)<>4 OR (SELECT COUNT(*) FROM dbo.Waits_Deltas)<>4 THROW 51000,'Incorrect view row counts',1;
IF EXISTS(
    SELECT 1 FROM (SELECT ServerName,CheckDate FROM dbo.Expected WHERE ElapsedSeconds IS NOT NULL) e
    FULL OUTER JOIN (SELECT ServerName,CheckDate,COUNT(*) AS Copies FROM dbo.Files_Deltas GROUP BY ServerName,CheckDate) d
    ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate
    WHERE e.ServerName IS NULL OR d.ServerName IS NULL OR d.Copies<>1)
    THROW 51000,'Missing, extra, or duplicate Files delta key.',1;
IF EXISTS(
    SELECT 1 FROM (SELECT ServerName,CheckDate FROM dbo.Expected WHERE ElapsedSeconds IS NOT NULL) e
    FULL OUTER JOIN (SELECT ServerName,CheckDate,COUNT(*) AS Copies FROM dbo.Perfmon_Deltas GROUP BY ServerName,CheckDate) d
    ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate
    WHERE e.ServerName IS NULL OR d.ServerName IS NULL OR d.Copies<>1)
    THROW 51000,'Missing, extra, or duplicate Perfmon delta key.',1;
IF EXISTS(
    SELECT 1 FROM (SELECT ServerName,CheckDate FROM dbo.Expected WHERE ElapsedSeconds IS NOT NULL) e
    FULL OUTER JOIN (SELECT ServerName,CheckDate,COUNT(*) AS Copies FROM dbo.Waits_Deltas GROUP BY ServerName,CheckDate) d
    ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate
    WHERE e.ServerName IS NULL OR d.ServerName IS NULL OR d.Copies<>1)
    THROW 51000,'Missing, extra, or duplicate Waits delta key.',1;
IF EXISTS(SELECT 1 FROM dbo.Files_Deltas d JOIN dbo.Expected e ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate WHERE d.num_of_reads IS NULL OR d.num_of_reads<>1000 OR d.ElapsedSeconds IS NULL OR d.ElapsedSeconds<>e.ElapsedSeconds OR e.ElapsedSeconds IS NULL) THROW 51000,'Incorrect file delta',1;
IF EXISTS(SELECT 1 FROM dbo.Perfmon_Deltas d JOIN dbo.Expected e ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate WHERE d.cntr_delta IS NULL OR d.cntr_delta<>1000 OR d.ElapsedSeconds IS NULL OR d.ElapsedSeconds<>e.ElapsedSeconds OR e.ElapsedSeconds IS NULL) THROW 51000,'Incorrect perfmon delta',1;
IF EXISTS(SELECT 1 FROM dbo.Waits_Deltas d JOIN dbo.Expected e ON e.ServerName=d.ServerName AND e.CheckDate=d.CheckDate WHERE d.wait_time_ms_delta IS NULL OR d.wait_time_ms_delta<>1000 OR d.ElapsedSeconds IS NULL OR d.ElapsedSeconds<>e.ElapsedSeconds OR e.ElapsedSeconds IS NULL) THROW 51000,'Incorrect wait delta',1;
IF EXISTS(SELECT 1 FROM dbo.OriginalViewIds i LEFT JOIN sys.views v ON i.object_id=v.object_id AND i.name=v.name WHERE v.object_id IS NULL) THROW 51000,'View object ID changed',1;
IF (SELECT COUNT(*) FROM sys.database_permissions WHERE grantee_principal_id=DATABASE_PRINCIPAL_ID('CodexDeltaReader') AND permission_name='SELECT')<>3 THROW 51000,'View permissions lost',1;
PRINT 'SERVER DELTAS AND UPGRADE PASS';

GRANT VIEW DEFINITION ON dbo.Files_Deltas TO CodexDeltaReader;
GRANT VIEW DEFINITION ON dbo.Perfmon_Deltas TO CodexDeltaReader;
GRANT VIEW DEFINITION ON dbo.Waits_Deltas TO CodexDeltaReader;
EXECUTE AS USER=N'CodexDeltaReader';
BEGIN TRY
    IF (SELECT COUNT(*) FROM sys.sql_modules WHERE definition LIKE '%FRK_ServerScopedDeltas_v1%') <> 3
        THROW 51000,'Collector cannot recognize the migrated views.',1;
    IF HAS_PERMS_BY_NAME(N'dbo.Files_Deltas', N'OBJECT', N'ALTER') <> 0
        THROW 51000,'Metadata visibility test unexpectedly has ALTER permission.',1;
    REVERT;
END TRY
BEGIN CATCH
    REVERT;
    THROW;
END CATCH;
SELECT object_id,modify_date INTO dbo.ViewModified FROM sys.views
WHERE name IN(N'Files_Deltas',N'Perfmon_Deltas',N'Waits_Deltas');
WAITFOR DELAY '00:00:01';
GO
EXEC master.dbo.sp_BlitzFirst @Seconds=1,@OutputDatabaseName=N'FRKDeltaSmoke',@OutputSchemaName=N'dbo',@OutputTableNameFileStats=N'Files',@OutputTableNamePerfmonStats=N'Perfmon',@OutputTableNameWaitStats=N'Waits';
GO
IF EXISTS(SELECT 1 FROM dbo.OriginalViewIds i LEFT JOIN sys.views v ON i.object_id=v.object_id AND i.name=v.name WHERE v.object_id IS NULL) THROW 51000,'Repeated collection changed a view object ID',1;
IF (SELECT COUNT(*) FROM sys.database_permissions WHERE grantee_principal_id=DATABASE_PRINCIPAL_ID('CodexDeltaReader') AND permission_name='SELECT')<>3 THROW 51000,'Repeated collection lost view permissions',1;
IF EXISTS(SELECT 1 FROM dbo.ViewModified m JOIN sys.views v ON v.object_id=m.object_id
          WHERE v.modify_date<>m.modify_date)
    THROW 51000,'Repeated collection unnecessarily altered a migrated view.',1;

DECLARE @LongSchema sysname=REPLICATE(N'S',128), @LongTable sysname=REPLICATE(N'F',120), @LongSQL nvarchar(max);
SET @LongSQL=N'CREATE SCHEMA '+QUOTENAME(@LongSchema)+N';';
EXEC(@LongSQL);
EXEC master.dbo.sp_BlitzFirst @Seconds=1,@OutputDatabaseName=N'FRKDeltaSmoke',@OutputSchemaName=@LongSchema,@OutputTableNameFileStats=@LongTable;
IF NOT EXISTS(SELECT 1 FROM sys.views v JOIN sys.sql_modules m ON m.object_id=v.object_id
 WHERE v.schema_id=SCHEMA_ID(@LongSchema) AND v.name=@LongTable+N'_Deltas' AND LEN(m.definition)>4000)
 THROW 51000,'Long-identifier view was truncated or the fixture did not exceed 4000 characters.',1;
PRINT 'Multi-server delta values, upgrades, permissions, and repeat behavior passed.';
USE master;
DROP DATABASE FRKDeltaSmoke;
--#STEP: sp_BlitzLock parses a real system_health ring-buffer deadlock
/* The runner creates two concurrent workers and asserts the parsed participants. */
--#STEP: sp_BlitzCache isolates analysis and all Excel export paths
EXEC FRKSmokeTest.sys.sp_executesql
     N'SELECT COUNT_BIG(*) FROM dbo.Posts WHERE Id > 10 /* FRK isolation workload */';
EXEC dbo.sp_BlitzCache @Top=100, @IgnoreSystemDBs=0, @SkipAnalysis=1, @HideSummary=1;
IF NOT EXISTS(SELECT 1 FROM ##BlitzCacheProcs WHERE SPID=@@SPID AND QueryHash IS NOT NULL)
    THROW 51000,'Isolation fixture has no cached statement.',1;
DELETE ##BlitzCacheProcs WHERE SPID=-9876;
INSERT ##BlitzCacheProcs(SPID,DatabaseName,QueryText,SqlHandle,QueryHash,QueryType,QueryPlanCost)
SELECT -9876,DatabaseName,N'  SELECT   123 /* FRK other session */  ',SqlHandle,QueryHash,N'Statement',-987
FROM ##BlitzCacheProcs WHERE SPID=@@SPID AND QueryHash IS NOT NULL;
DECLARE @OtherCount int=(SELECT COUNT(*) FROM ##BlitzCacheProcs WHERE SPID=-9876);
BEGIN TRY
    EXEC dbo.sp_BlitzCache @Top=100, @IgnoreSystemDBs=0, @HideSummary=1;
    IF NOT EXISTS(SELECT 1 FROM ##BlitzCacheProcs a JOIN ##BlitzCacheProcs b
                  ON a.SqlHandle=b.SqlHandle AND a.QueryHash=b.QueryHash
                  WHERE a.SPID=@@SPID AND b.SPID=-9876 AND a.QueryPlanCost>=0)
        THROW 51000,'Analysis did not exercise the shared plan handles.',1;
    IF EXISTS(SELECT 1 FROM ##BlitzCacheProcs WHERE SPID=-9876 AND QueryPlanCost<>-987)
        THROW 51000,'Analysis changed another session.',1;
    DECLARE @Modes TABLE(SortOrder varchar(20));
    INSERT @Modes VALUES('cpu'),('all'),('all avg');
    DECLARE @Sort varchar(20);
    WHILE EXISTS(SELECT 1 FROM @Modes)
    BEGIN
        SELECT TOP(1) @Sort=SortOrder FROM @Modes;
        EXEC dbo.sp_BlitzCache @Top=1, @DatabaseName=N'FRKSmokeTest',
             @HideSummary=1, @ExportToExcel=1, @SortOrder=@Sort;
        IF (SELECT COUNT(*) FROM ##BlitzCacheProcs WHERE SPID=-9876)<>@OtherCount
           OR EXISTS(SELECT 1 FROM ##BlitzCacheProcs WHERE SPID=-9876
                     AND (QueryText<>N'  SELECT   123 /* FRK other session */  ' OR QueryPlanCost<>-987))
            THROW 51000,'Excel export changed another session.',1;
        DELETE @Modes WHERE SortOrder=@Sort;
    END;
    DELETE ##BlitzCacheProcs WHERE SPID=-9876;
END TRY
BEGIN CATCH
    DELETE ##BlitzCacheProcs WHERE SPID=-9876;
    THROW;
END CATCH;
PRINT 'Analysis, direct export, all, and all avg preserved the other session.';
--#STEP: sp_BlitzAnalysis defaults and isolates output schemas
/* The runner checks three result sets using analysis-schema-regression.sql. */

--#STEP: sp_BlitzBackups excludes redundant copy-only logs
IF DB_ID(N'FRKLogSource') IS NOT NULL OR DB_ID(N'FRKLogHistory') IS NOT NULL
    THROW 51000, 'Backup overlap fixture already exists.', 1;
BEGIN TRY
    EXEC(N'CREATE DATABASE FRKLogSource;');
    EXEC(N'CREATE DATABASE FRKLogHistory;');
END TRY
BEGIN CATCH
    IF DB_ID(N'FRKLogHistory') IS NOT NULL DROP DATABASE FRKLogHistory;
    IF DB_ID(N'FRKLogSource') IS NOT NULL DROP DATABASE FRKLogSource;
    THROW;
END CATCH;
GO
DECLARE @Root nvarchar(512) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath')),
        @Separator nchar(1), @File nvarchar(512), @Definition nvarchar(max), @DeleteBefore datetime=DATEADD(day,1,GETDATE());
SET @Separator = CASE WHEN CHARINDEX(N'/', @Root)>0 THEN N'/' ELSE N'\' END;
IF RIGHT(@Root,1)<>@Separator SET @Root += @Separator;
SET @Root += N'FRKLog_' + REPLACE(CONVERT(nvarchar(36),NEWID()),N'-',N'') + @Separator;
BEGIN TRY
    EXEC master.dbo.xp_create_subdir @Root;
    ALTER DATABASE FRKLogSource SET RECOVERY FULL;
    EXEC FRKLogSource.sys.sp_executesql N'CREATE TABLE dbo.Proof(Id int PRIMARY KEY); INSERT dbo.Proof VALUES(1);';
    SET @File=@Root+N'full.bak';
    BACKUP DATABASE FRKLogSource TO DISK=@File WITH INIT;
    INSERT FRKLogSource.dbo.Proof VALUES(2);
    SET @File=@Root+N'diff.bak';
    BACKUP DATABASE FRKLogSource TO DISK=@File WITH DIFFERENTIAL, INIT;
    INSERT FRKLogSource.dbo.Proof VALUES(3);
    SET @File=@Root+N'copy.trn';
    BACKUP LOG FRKLogSource TO DISK=@File WITH COPY_ONLY, INIT;
    INSERT FRKLogSource.dbo.Proof VALUES(4);
    SET @File=@Root+N'regular.trn';
    BACKUP LOG FRKLogSource TO DISK=@File WITH INIT;
    INSERT FRKLogSource.dbo.Proof VALUES(5);
    SET @File=@Root+N'endpoint.trn';
    BACKUP LOG FRKLogSource TO DISK=@File WITH COPY_ONLY, INIT;

    SELECT * INTO FRKLogHistory.dbo.backupset FROM msdb.dbo.backupset WHERE database_name=N'FRKLogSource' AND database_guid=(SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID(N'FRKLogSource'));
    SELECT * INTO FRKLogHistory.dbo.backupmediafamily FROM msdb.dbo.backupmediafamily
        WHERE media_set_id IN(SELECT media_set_id FROM FRKLogHistory.dbo.backupset);
    DECLARE @Copy int=(SELECT MIN(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='L'),
            @Regular int=(SELECT backup_set_id FROM FRKLogHistory.dbo.backupset WHERE type='L' AND is_copy_only=0),
            @Endpoint int=(SELECT MAX(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='L');
    IF (SELECT COUNT(*) FROM FRKLogHistory.dbo.backupset)<>5 OR @Copy IS NULL OR @Regular IS NULL OR @Endpoint=@Copy
        THROW 51000, 'Native backup history fixture is incomplete.', 1;
    IF NOT EXISTS(SELECT 1 FROM FRKLogHistory.dbo.backupset c JOIN FRKLogHistory.dbo.backupset r
        ON r.backup_set_id=@Regular AND r.first_lsn<=c.first_lsn AND r.last_lsn>=c.last_lsn
        WHERE c.backup_set_id=@Copy)
        THROW 51000, 'The regular backup does not cover the copy-only interval.', 1;
    /* Deterministic durations in the private history copy; native LSNs/sizes remain intact. */
    UPDATE FRKLogHistory.dbo.backupset SET backup_finish_date=DATEADD(second,
        CASE WHEN type='D' THEN 10 WHEN type='I' THEN 20 WHEN backup_set_id=@Copy THEN 30
             WHEN backup_set_id=@Regular THEN 40 ELSE 50 END,backup_start_date);
    SELECT * INTO FRKLogHistory.dbo.AllBackupSets FROM FRKLogHistory.dbo.backupset;
    CREATE TABLE #FRKRecoveryProof(full_backup_set_id int,log_backup_set_id int, log_backups int, log_file_size_mb decimal(18,2), log_time_seconds int);
    CREATE TABLE #FRKBackupProof(RTOWorstCaseMinutes decimal(18,2));
    CREATE TABLE #FRKDiffProof(diff_backup_set_id int,diff_time_seconds int);
    CREATE TABLE #FRKRPOProof(Minutes decimal(18,1),Endpoint int,PriorBackup int);
    CREATE TABLE #FRKWarningProof(Finding nvarchar(200));
    /* Copy the installed procedure into the isolated fixture database. Only add result
       capture before teardown; all production queries and calculations run unchanged. */
    SELECT @Definition=definition FROM sys.sql_modules WHERE object_id=OBJECT_ID(N'dbo.sp_BlitzBackups');
    SET @Definition=REPLACE(@Definition,N'ALTER PROCEDURE',N'CREATE PROCEDURE');
    IF CHARINDEX(N'DROP TABLE #Backups, #Warnings, #Recoverability, #RTORecoveryPoints',@Definition)=0
        THROW 51000, 'Cannot locate the production result-capture point.', 1;
    SET @Definition=REPLACE(@Definition,N'DROP TABLE #Backups, #Warnings, #Recoverability, #RTORecoveryPoints',
        N'INSERT #FRKRecoveryProof SELECT full_backup_set_id,log_backup_set_id,log_backups,log_file_size_mb,log_time_seconds FROM #RTORecoveryPoints WHERE log_last_lsn IS NOT NULL;
          INSERT #FRKBackupProof SELECT RTOWorstCaseMinutes FROM #Backups;
          INSERT #FRKRPOProof SELECT RPOWorstCaseMinutes,RPOWorstCaseBackupSetID,RPOWorstCaseBackupSetIDPrior FROM #Backups;
          INSERT #FRKDiffProof SELECT diff_backup_set_id,diff_time_seconds FROM #RTORecoveryPoints WHERE log_last_lsn IS NULL AND diff_backup_set_id IS NOT NULL;
          INSERT #FRKWarningProof SELECT Finding FROM #Warnings WHERE CheckId IN(14,15,16);
          DROP TABLE #Backups, #Warnings, #Recoverability, #RTORecoveryPoints');
    EXEC FRKLogHistory.sys.sp_executesql @Definition;
    /* Focused LSN coverage cases: first gap, middle gap, overlapping replacement. */
    DECLARE @GapCase int=1;
    WHILE @GapCase<=3
    BEGIN
        UPDATE FRKLogHistory.dbo.backupset SET first_lsn=0,last_lsn=100 WHERE type='D';
        UPDATE FRKLogHistory.dbo.backupset SET first_lsn=100,last_lsn=120 WHERE type='I';
        UPDATE FRKLogHistory.dbo.backupset SET first_lsn=120,last_lsn=150 WHERE backup_set_id=@Copy;
        UPDATE FRKLogHistory.dbo.backupset SET first_lsn=150,last_lsn=180 WHERE backup_set_id=@Regular;
        UPDATE FRKLogHistory.dbo.backupset SET first_lsn=180,last_lsn=200 WHERE backup_set_id=@Endpoint;
        IF @GapCase=1 UPDATE FRKLogHistory.dbo.backupset SET first_lsn=121 WHERE backup_set_id=@Copy;
        IF @GapCase>=2 DELETE FRKLogHistory.dbo.backupset WHERE backup_set_id=@Regular;
        IF @GapCase=3 UPDATE FRKLogHistory.dbo.backupset SET last_lsn=180 WHERE backup_set_id=@Copy;
        EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
        IF @GapCase<3 AND (EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
            OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable'))
            THROW 51000,'Incomplete log coverage received an RTO estimate.',1;
        IF @GapCase=3 AND NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
            THROW 51000,'Overlapping replacement did not cover the missing log.',1;
        DELETE #FRKDiffProof; DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
        DROP TABLE FRKLogHistory.dbo.backupset;
        SELECT * INTO FRKLogHistory.dbo.backupset FROM FRKLogHistory.dbo.AllBackupSets;
        SET @GapCase+=1;
    END;
    DECLARE @Case int=1, @ExpectedCount int, @ExpectedSeconds int, @ExpectedRTO decimal(18,2), @ExpectedMB decimal(18,2);
    WHILE @Case<=8
    BEGIN
        IF @Case=2 DELETE FRKLogHistory.dbo.backupset WHERE backup_set_id=@Endpoint;
        IF @Case=3
        BEGIN
            IF EXISTS(SELECT 1 FROM FRKLogHistory.dbo.backupset WHERE backup_set_id=@Endpoint)
                THROW 51000,'Case 2 failed to remove the endpoint before case 3.',1;
            DELETE FRKLogHistory.dbo.backupset WHERE backup_set_id=@Regular;
        END;
        IF @Case=4 DELETE FRKLogHistory.dbo.backupset WHERE type='I';
        IF @Case=5
        BEGIN
            DROP TABLE FRKLogHistory.dbo.backupset;
            SELECT * INTO FRKLogHistory.dbo.backupset FROM FRKLogHistory.dbo.AllBackupSets WHERE backup_set_id<>@Endpoint;
            UPDATE FRKLogHistory.dbo.backupset SET first_recovery_fork_guid=NULL,last_recovery_fork_guid=NULL;
        END;
        IF @Case=6
        BEGIN
            DECLARE @ForkA uniqueidentifier=NEWID(), @ForkB uniqueidentifier=NEWID();
            UPDATE FRKLogHistory.dbo.backupset SET first_recovery_fork_guid=@ForkA,last_recovery_fork_guid=@ForkA;
            UPDATE FRKLogHistory.dbo.backupset SET last_recovery_fork_guid=@ForkB WHERE backup_set_id=@Copy;
        END;
        IF @Case=7
        BEGIN
            UPDATE FRKLogHistory.dbo.backupset SET first_recovery_fork_guid=@ForkA,last_recovery_fork_guid=@ForkA;
            UPDATE FRKLogHistory.dbo.backupmediafamily SET physical_device_name=N'/dev/null'
              WHERE media_set_id=(SELECT media_set_id FROM FRKLogHistory.dbo.backupset WHERE backup_set_id=@Copy);
        END;
        IF @Case=8 UPDATE FRKLogHistory.dbo.backupmediafamily SET physical_device_name=N'NUL'
          WHERE media_set_id=(SELECT media_set_id FROM FRKLogHistory.dbo.backupset WHERE backup_set_id=@Regular);
        SET @ExpectedCount=CASE WHEN @Case=1 THEN 2 ELSE 1 END;
        SET @ExpectedSeconds=CASE @Case WHEN 1 THEN 90 WHEN 2 THEN 40 WHEN 5 THEN 40 WHEN 7 THEN 40 ELSE 30 END;
        SET @ExpectedRTO=CASE @Case WHEN 1 THEN 2.00 WHEN 2 THEN 1.20 WHEN 3 THEN 1.00 WHEN 5 THEN 1.20 WHEN 7 THEN 1.20 ELSE 0.70 END;
        SELECT @ExpectedMB=CONVERT(decimal(18,2),SUM(backup_size)/1048576.0)
          FROM FRKLogHistory.dbo.backupset WHERE backup_set_id IN
            (CASE WHEN @Case<=2 OR @Case IN(5,7) THEN @Regular ELSE @Copy END,CASE WHEN @Case=1 THEN @Endpoint ELSE NULL END);
        EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
        IF (@Case<=5 OR @Case=7) AND ((SELECT COUNT(*) FROM #FRKRecoveryProof)<>1 OR NOT EXISTS
            (SELECT 1 FROM #FRKRecoveryProof WHERE log_backup_set_id=CASE WHEN @Case=1 THEN @Endpoint WHEN @Case IN(2,5,7) THEN @Regular ELSE @Copy END AND full_backup_set_id<>log_backup_set_id AND log_backups=@ExpectedCount
             AND log_time_seconds=@ExpectedSeconds AND log_file_size_mb=@ExpectedMB))
            THROW 51000, 'Incorrect log count, size, or duration for the actual backup chain.', 1;
        SELECT @Case AS TestCase, @ExpectedRTO AS ExpectedRTO, * FROM #FRKBackupProof;
        IF (@Case<=5 OR @Case=7) AND ((SELECT COUNT(*) FROM #FRKBackupProof)<>1 OR NOT EXISTS
            (SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes=@ExpectedRTO))
            THROW 51000, 'Incorrect user-visible RTO for the actual backup chain.', 1;
        IF @Case IN(6,8) AND (EXISTS(SELECT 1 FROM #FRKRecoveryProof) OR
            (SELECT COUNT(*) FROM #FRKBackupProof)<>1 OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL))
            THROW 51000,'Ambiguous or discarded backup history reported an RTO estimate.',1;
        IF @Case=7 AND NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'Backup to discard device') THROW 51000,'Linux discard-device warning absent.',1;
        IF @Case=5 AND NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'Recovery fork metadata missing') THROW 51000,'Missing fork metadata warning absent.',1;
        IF @Case IN(6,8) AND NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable') THROW 51000,'Unavailable RTO did not explain the limitation.',1;
        DELETE #FRKWarningProof;
        DELETE #FRKRecoveryProof;
        DELETE #FRKBackupProof; DELETE #FRKRPOProof;
        SET @Case+=1;
    END;
    /* SIMPLE-style full/differential history has a differential endpoint without logs. */
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM FRKLogHistory.dbo.AllBackupSets WHERE type IN('D','I');
    UPDATE FRKLogHistory.dbo.backupset SET backup_start_date=DATEADD(hour,-2,GETDATE()),
      backup_finish_date=DATEADD(second,10,DATEADD(hour,-2,GETDATE())) WHERE type='D';
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF (SELECT COUNT(*) FROM #FRKDiffProof)<>1 OR NOT EXISTS(SELECT 1 FROM #FRKDiffProof WHERE diff_time_seconds=20)
       OR NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes=0.50)
        THROW 51000,'Differential-only recovery point omitted its differential.',1;
    DELETE #FRKDiffProof; DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    /* Equal intervals prefer the regular backup's duration and endpoint ID. */
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM FRKLogHistory.dbo.AllBackupSets WHERE backup_set_id<>@Endpoint;
    UPDATE c SET first_lsn=r.first_lsn,last_lsn=r.last_lsn
      FROM FRKLogHistory.dbo.backupset c CROSS JOIN FRKLogHistory.dbo.backupset r
      WHERE c.backup_set_id=@Copy AND r.backup_set_id=@Regular;
    UPDATE m SET physical_device_name=n.physical_device_name FROM FRKLogHistory.dbo.backupmediafamily m
      JOIN msdb.dbo.backupmediafamily n ON n.media_set_id=m.media_set_id AND n.family_sequence_number=m.family_sequence_number;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF (SELECT COUNT(*) FROM #FRKRecoveryProof)<>1 OR NOT EXISTS
      (SELECT 1 FROM #FRKRecoveryProof WHERE log_backup_set_id=@Regular AND log_backups=1 AND log_time_seconds=40)
        THROW 51000,'Equal intervals did not prefer the regular backup.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    ALTER TABLE FRKLogHistory.dbo.backupset ALTER COLUMN is_copy_only bit NULL;
    UPDATE FRKLogHistory.dbo.backupset SET is_copy_only=NULL WHERE backup_set_id=@Copy;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF (SELECT COUNT(*) FROM #FRKRecoveryProof)<>1 OR NOT EXISTS
      (SELECT 1 FROM #FRKRecoveryProof WHERE log_backup_set_id=@Regular AND log_backups=1 AND log_time_seconds=40)
        THROW 51000,'Unknown copy-only metadata sorted before a known regular backup.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    /* Old NULL metadata and newly pushed known metadata still share one estimate. */
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM FRKLogHistory.dbo.AllBackupSets WHERE backup_set_id<>@Endpoint;
    UPDATE FRKLogHistory.dbo.backupset SET first_recovery_fork_guid=NULL,last_recovery_fork_guid=NULL WHERE backup_set_id=@Copy;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF (SELECT COUNT(*) FROM #FRKRecoveryProof)<>1 OR NOT EXISTS
      (SELECT 1 FROM #FRKRecoveryProof WHERE log_backup_set_id=@Regular AND log_backups=1 AND log_time_seconds=40)
      OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'Recovery fork metadata missing')
        THROW 51000,'Mixed unknown and known fork metadata double-counted covered logs.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DELETE m FROM FRKLogHistory.dbo.backupmediafamily m JOIN FRKLogHistory.dbo.backupset b
      ON b.media_set_id=m.media_set_id WHERE b.backup_set_id=@Copy;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes=1.20)
       OR EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Optional copy-only media gap suppressed the healthy regular chain.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    /* A differential with an unknown base is optional; full plus logs remains valid. */
    UPDATE FRKLogHistory.dbo.backupset SET differential_base_guid=NULL WHERE type='I';
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF (SELECT COUNT(*) FROM #FRKRecoveryProof)<>1 OR NOT EXISTS
      (SELECT 1 FROM #FRKRecoveryProof WHERE log_backup_set_id=@Regular AND log_backups=1 AND log_time_seconds=40)
      OR NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes=CAST(50.0/60 AS decimal(18,1)))
        THROW 51000,'Unknown differential base did not use the complete full-plus-log path.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    /* Unknown copy-only metadata on discard media must not produce a numeric RTO. */
    ALTER TABLE FRKLogHistory.dbo.backupset ALTER COLUMN is_copy_only bit NULL;
    UPDATE FRKLogHistory.dbo.backupset SET is_copy_only=NULL WHERE backup_set_id=@Regular;
    UPDATE m SET physical_device_name=N'/dev/null' FROM FRKLogHistory.dbo.backupmediafamily m
      JOIN FRKLogHistory.dbo.backupset b ON b.media_set_id=m.media_set_id WHERE b.backup_set_id=@Regular;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF EXISTS(SELECT 1 FROM #FRKRecoveryProof) OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
      OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Unknown copy-only metadata allowed a discard log into RTO.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    /* A later full must not erase the overlapping endpoint of the earlier full. */
    INSERT FRKLogSource.dbo.Proof VALUES(6);
    SET @File=@Root+N'full2.bak';
    BACKUP DATABASE FRKLogSource TO DISK=@File WITH INIT;
    INSERT FRKLogSource.dbo.Proof VALUES(7);
    EXEC FRKLogSource.sys.sp_executesql N'CHECKPOINT;';
    SET @File=@Root+N'current.trn';
    BACKUP LOG FRKLogSource TO DISK=@File WITH INIT;
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM msdb.dbo.backupset
      WHERE database_name=N'FRKLogSource' AND database_guid=(SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID(N'FRKLogSource'));
    DROP TABLE FRKLogHistory.dbo.backupmediafamily;
    SELECT * INTO FRKLogHistory.dbo.backupmediafamily FROM msdb.dbo.backupmediafamily
      WHERE media_set_id IN(SELECT media_set_id FROM FRKLogHistory.dbo.backupset);
    UPDATE FRKLogHistory.dbo.backupset SET backup_finish_date=DATEADD(second,
        CASE WHEN type='D' THEN 10 WHEN type='I' THEN 20 WHEN backup_set_id=@Copy THEN 30
             WHEN backup_set_id=@Regular THEN 40 ELSE 50 END,backup_start_date);
    DECLARE @BoundaryLog int=(SELECT MAX(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='L');
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF (SELECT COUNT(*) FROM #FRKRecoveryProof)<>2 OR NOT EXISTS
      (SELECT 1 FROM #FRKRecoveryProof WHERE log_backup_set_id=@BoundaryLog AND log_backups=2 AND log_time_seconds=90
       AND full_backup_set_id=(SELECT MIN(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='D'))
        THROW 51000,'Older full lost its overlapping log endpoint or selected a different database.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    UPDATE FRKLogHistory.dbo.backupset SET backup_start_date=DATEADD(hour,-2,GETDATE()),
      backup_finish_date=DATEADD(second,10,DATEADD(hour,-2,GETDATE()))
      WHERE backup_set_id=(SELECT MIN(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='D');
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF (SELECT COUNT(*) FROM #FRKRecoveryProof)<>2 OR NOT EXISTS
      (SELECT 1 FROM #FRKRecoveryProof WHERE log_backup_set_id=@BoundaryLog AND log_backups=2 AND log_time_seconds=90
       AND full_backup_set_id=(SELECT MIN(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='D'))
        THROW 51000,'Pre-window anchor was omitted when a newer full existed.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM msdb.dbo.backupset
      WHERE database_name=N'FRKLogSource' AND database_guid=(SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID(N'FRKLogSource'));
    DECLARE @CurrentFull int=(SELECT MAX(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='D'),
            @CurrentLog int=(SELECT MAX(backup_set_id) FROM FRKLogHistory.dbo.backupset WHERE type='L');
    UPDATE FRKLogHistory.dbo.backupset SET backup_start_date=DATEADD(day,-10,GETDATE()),
       backup_finish_date=DATEADD(second,10,DATEADD(day,-10,GETDATE())),first_recovery_fork_guid=@ForkB,last_recovery_fork_guid=@ForkB
       WHERE backup_set_id<@CurrentFull;
    /* A .007 datetime boundary exposed datetime2 promotion losing the anchor itself. */
    DECLARE @AnchorTime datetime=DATEADD(millisecond,7,DATEADD(hour,DATEDIFF(hour,0,GETDATE())-2,0));
    UPDATE FRKLogHistory.dbo.backupset SET backup_start_date=@AnchorTime,
       backup_finish_date=DATEADD(second,10,@AnchorTime),first_recovery_fork_guid=@ForkA,last_recovery_fork_guid=@ForkA
       WHERE backup_set_id=@CurrentFull;
    UPDATE FRKLogHistory.dbo.backupset SET first_recovery_fork_guid=@ForkA,last_recovery_fork_guid=@ForkA WHERE backup_set_id=@CurrentLog;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    SELECT @CurrentFull AS CurrentFull,@CurrentLog AS CurrentLog; SELECT * FROM #FRKRecoveryProof; SELECT * FROM #FRKWarningProof;
    IF (SELECT COUNT(*) FROM #FRKRecoveryProof)<>1 OR NOT EXISTS
      (SELECT 1 FROM #FRKRecoveryProof WHERE full_backup_set_id=@CurrentFull AND log_backup_set_id=@CurrentLog AND log_backups=1)
      OR EXISTS(SELECT 1 FROM #FRKWarningProof)
      OR NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
        THROW 51000,'An ancient fork suppressed or contaminated the current recovery chain.',1;
    IF NOT EXISTS(SELECT 1 FROM #FRKRPOProof WHERE Minutes IS NOT NULL AND Endpoint=@CurrentLog AND PriorBackup=@CurrentFull)
        THROW 51000,'Newly visible old-full history omitted its RPO fields.',1;
    SELECT * INTO #FRKEndpointSave FROM FRKLogHistory.dbo.backupset WHERE backup_set_id=@CurrentLog;
    UPDATE FRKLogHistory.dbo.backupset SET type='I',is_damaged=1 WHERE backup_set_id=@CurrentLog;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Old full became an out-of-window standalone endpoint.',1;
    UPDATE b SET type=s.type,is_damaged=s.is_damaged FROM FRKLogHistory.dbo.backupset b JOIN #FRKEndpointSave s ON b.backup_set_id=s.backup_set_id;
    DROP TABLE #FRKEndpointSave;
    /* Merged sources cannot share an unqualified media_set_id mapping safely. */
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    UPDATE FRKLogHistory.dbo.backupset SET server_name=N'OtherSource' WHERE backup_set_id=@CurrentLog;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Merged source media IDs were treated as unambiguous.',1;
    UPDATE b SET server_name=n.server_name FROM FRKLogHistory.dbo.backupset b
      JOIN msdb.dbo.backupset n ON b.backup_set_id=n.backup_set_id;
    /* A media table with missing candidate rows is also incomplete metadata. */
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DELETE m FROM FRKLogHistory.dbo.backupmediafamily m JOIN FRKLogHistory.dbo.backupset b
      ON b.media_set_id=m.media_set_id WHERE b.backup_set_id=@CurrentLog;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF EXISTS(SELECT 1 FROM #FRKRecoveryProof) OR (SELECT COUNT(*) FROM #FRKBackupProof)<>1
       OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Missing candidate media rows were treated as usable backups.',1;
    /* Missing media metadata must produce an explained NULL estimate, not an error. */
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DROP TABLE FRKLogHistory.dbo.backupmediafamily;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF EXISTS(SELECT 1 FROM #FRKRecoveryProof) OR (SELECT COUNT(*) FROM #FRKBackupProof)<>1
       OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Missing media metadata was not handled explicitly.',1;
    SELECT * INTO FRKLogHistory.dbo.backupmediafamily FROM msdb.dbo.backupmediafamily
      WHERE media_set_id IN(SELECT media_set_id FROM FRKLogHistory.dbo.backupset);

    /* No usable preceding full: do not silently lose the database or invent an RTO. */
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DELETE FRKLogHistory.dbo.backupset WHERE backup_set_id<@CurrentFull;
    UPDATE m SET physical_device_name=N'NUL' FROM FRKLogHistory.dbo.backupmediafamily m
      JOIN FRKLogHistory.dbo.backupset b ON b.media_set_id=m.media_set_id WHERE b.backup_set_id=@CurrentFull;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF EXISTS(SELECT 1 FROM #FRKRecoveryProof) OR (SELECT COUNT(*) FROM #FRKBackupProof)<>1
       OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Unusable preceding full did not produce an explained NULL RTO.',1;

    /* A discarded full/diff alternative must not suppress the older usable chain. */
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM msdb.dbo.backupset
      WHERE database_name=N'FRKLogSource' AND database_guid=(SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID(N'FRKLogSource'));
    UPDATE m SET physical_device_name=N'NUL' FROM FRKLogHistory.dbo.backupmediafamily m
      JOIN FRKLogHistory.dbo.backupset b ON b.media_set_id=m.media_set_id WHERE b.type='I';
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
       OR NOT EXISTS(SELECT 1 FROM #FRKRecoveryProof WHERE full_backup_set_id<@CurrentFull)
       OR NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
        THROW 51000,'Discarded full/diff alternatives suppressed a usable chain.',1;

    /* A regular discard log before the window still breaks the selected chain. */
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DELETE FRKLogHistory.dbo.backupset WHERE backup_set_id=@CurrentFull;
    UPDATE FRKLogHistory.dbo.backupset SET backup_start_date=DATEADD(hour,-2,GETDATE()),
      backup_finish_date=DATEADD(second,10,DATEADD(hour,-2,GETDATE())) WHERE backup_set_id<>@CurrentLog;
    UPDATE m SET physical_device_name=N'NUL' FROM FRKLogHistory.dbo.backupmediafamily m
      JOIN FRKLogHistory.dbo.backupset b ON b.media_set_id=m.media_set_id WHERE b.backup_set_id=@Regular;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory',@HoursBack=1;
    IF EXISTS(SELECT 1 FROM #FRKRecoveryProof) OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Pre-window discard log did not suppress the broken chain.',1;
    /* Damaged full/diff alternatives are optional; a damaged regular log breaks the chain. */
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM msdb.dbo.backupset
      WHERE database_name=N'FRKLogSource' AND database_guid=(SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID(N'FRKLogSource'));
    DROP TABLE FRKLogHistory.dbo.backupmediafamily;
    SELECT * INTO FRKLogHistory.dbo.backupmediafamily FROM msdb.dbo.backupmediafamily
      WHERE media_set_id IN(SELECT media_set_id FROM FRKLogHistory.dbo.backupset);
    UPDATE FRKLogHistory.dbo.backupset SET is_damaged=1 WHERE type='I' OR backup_set_id=@CurrentFull;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF EXISTS(SELECT 1 FROM #FRKRecoveryProof WHERE full_backup_set_id=@CurrentFull)
       OR NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
        THROW 51000,'Damaged full/diff alternatives displaced the usable chain.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    UPDATE FRKLogHistory.dbo.backupset SET is_damaged=1 WHERE backup_set_id=@Regular;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF EXISTS(SELECT 1 FROM #FRKRecoveryProof) OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Damaged regular log received a restore estimate.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DELETE FRKLogHistory.dbo.backupset WHERE type<>'D';
    UPDATE FRKLogHistory.dbo.backupset SET is_damaged=1;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF (SELECT COUNT(*) FROM #FRKBackupProof)<>1 OR EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Entirely damaged full history disappeared instead of explaining NULL RTO.',1;
    /* A real striped full requires metadata for both media families. */
    DECLARE @SecondFile nvarchar(512)=@Root+N'striped2.bak',
      @MirrorFirst nvarchar(512)=@Root+N'mirror1.bak',@MirrorSecond nvarchar(512)=@Root+N'mirror2.bak';
    SET @File=@Root+N'striped1.bak';
    BACKUP DATABASE FRKLogSource TO DISK=@File,DISK=@SecondFile
      MIRROR TO DISK=@MirrorFirst,DISK=@MirrorSecond WITH COPY_ONLY,INIT,FORMAT;
    DECLARE @StripedFull int=(SELECT MAX(backup_set_id) FROM msdb.dbo.backupset WHERE database_name=N'FRKLogSource');
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT * INTO FRKLogHistory.dbo.backupset FROM msdb.dbo.backupset WHERE backup_set_id=@StripedFull;
    DROP TABLE FRKLogHistory.dbo.backupmediafamily;
    SELECT * INTO FRKLogHistory.dbo.backupmediafamily FROM msdb.dbo.backupmediafamily
      WHERE media_set_id IN(SELECT media_set_id FROM FRKLogHistory.dbo.backupset);
    IF (SELECT COUNT(*) FROM FRKLogHistory.dbo.backupmediafamily)<>4
        THROW 51000,'Mirrored fixture did not produce two copies of two families.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
        THROW 51000,'Complete striped metadata did not permit an estimate.',1;
    /* SQL Server can restore one family from each different mirror. */
    DELETE FRKLogHistory.dbo.backupmediafamily WHERE (mirror=0 AND family_sequence_number=2)
      OR (mirror=1 AND family_sequence_number=1);
    RESTORE VERIFYONLY FROM DISK=@File,DISK=@MirrorSecond;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
        THROW 51000,'Interchangeable families from different mirrors were rejected.',1;
    DROP TABLE FRKLogHistory.dbo.backupmediafamily;
    SELECT * INTO FRKLogHistory.dbo.backupmediafamily FROM msdb.dbo.backupmediafamily
      WHERE media_set_id IN(SELECT media_set_id FROM FRKLogHistory.dbo.backupset);
    UPDATE FRKLogHistory.dbo.backupmediafamily SET physical_device_name=N'NUL' WHERE mirror=0;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
        THROW 51000,'A discard mirror suppressed another usable mirror.',1;
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    DELETE FRKLogHistory.dbo.backupmediafamily WHERE family_sequence_number=2;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
       OR NOT EXISTS(SELECT 1 FROM #FRKWarningProof WHERE Finding=N'RTO estimate unavailable')
        THROW 51000,'Missing stripe family received a restore estimate.',1;
    /* Exercise the unmodified push path with four-part local-server names.
       Precreate the destination so this tests insertion/mapping without remote DDL. */
    DROP TABLE FRKLogHistory.dbo.backupset;
    SELECT TOP(0) * INTO FRKLogHistory.dbo.backupset FROM msdb.dbo.backupset;
    DECLARE @LocalServer sysname=@@SERVERNAME;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @PushBackupHistoryToListener=1,
      @WriteBackupsToListenerName=@LocalServer,@WriteBackupsToDatabaseName=N'FRKLogHistory',@WriteBackupsLastHours=1;
    IF NOT EXISTS(SELECT 1 FROM FRKLogHistory.dbo.backupset WHERE database_name=N'FRKLogSource')
        THROW 51000,'History push did not insert fixture backups.',1;
    IF EXISTS(
      SELECT backup_set_uuid,first_family_number,last_family_number,first_recovery_fork_guid,last_recovery_fork_guid,fork_point_lsn,
        differential_base_lsn,differential_base_guid,is_copy_only FROM msdb.dbo.backupset
      WHERE database_name=N'FRKLogSource' AND database_guid=(SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID(N'FRKLogSource'))
      EXCEPT
      SELECT backup_set_uuid,first_family_number,last_family_number,first_recovery_fork_guid,last_recovery_fork_guid,fork_point_lsn,
        differential_base_lsn,differential_base_guid,is_copy_only FROM FRKLogHistory.dbo.backupset)
        THROW 51000,'History push lost or mis-mapped recovery metadata.',1;
    EXEC FRKLogHistory.sys.sp_executesql N'IF EXISTS(SELECT 1 FROM dbo.backupset WHERE frk_media_is_usable IS NULL OR frk_media_has_discard IS NULL) THROW 51000,''Push omitted media facts.'',1;';
    /* No current push rows: retained full facts must still be backfilled. */
    EXEC FRKLogHistory.sys.sp_executesql N'UPDATE dbo.backupset SET frk_media_is_usable=NULL,frk_media_has_discard=NULL WHERE type=''D'';';
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @PushBackupHistoryToListener=1,
      @WriteBackupsToListenerName=@LocalServer,@WriteBackupsToDatabaseName=N'FRKLogHistory',@WriteBackupsLastHours=0;
    EXEC FRKLogHistory.sys.sp_executesql N'IF EXISTS(SELECT 1 FROM dbo.backupset WHERE type=''D'' AND (frk_media_is_usable IS NULL OR frk_media_has_discard IS NULL)) THROW 51000,''Retained full media facts were not refreshed.'',1;';
    DROP TABLE FRKLogHistory.dbo.backupmediafamily;
    DELETE FRKLogHistory.dbo.backupset WHERE database_guid<>(SELECT database_guid FROM sys.database_recovery_status WHERE database_id=DB_ID(N'FRKLogSource'));
    DELETE #FRKRecoveryProof; DELETE #FRKBackupProof; DELETE #FRKRPOProof; DELETE #FRKWarningProof;
    EXEC FRKLogHistory.dbo.sp_BlitzBackups @MSDBName=N'FRKLogHistory';
    IF NOT EXISTS(SELECT 1 FROM #FRKBackupProof WHERE RTOWorstCaseMinutes IS NOT NULL)
        THROW 51000,'Built-in pushed history cannot produce RTO without a media table.',1;
    DROP DATABASE FRKLogHistory;
    DROP DATABASE FRKLogSource;
    EXEC master.dbo.xp_delete_file 0,@Root,N'bak',@DeleteBefore;
    EXEC master.dbo.xp_delete_file 0,@Root,N'trn',@DeleteBefore;
END TRY
BEGIN CATCH
    IF DB_ID(N'FRKLogHistory') IS NOT NULL DROP DATABASE FRKLogHistory;
    IF DB_ID(N'FRKLogSource') IS NOT NULL DROP DATABASE FRKLogSource;
    EXEC master.dbo.xp_delete_file 0,@Root,N'bak',@DeleteBefore;
    EXEC master.dbo.xp_delete_file 0,@Root,N'trn',@DeleteBefore;
    THROW;
END CATCH;
PRINT 'PASS: overlapping copy-only logs, copy-only endpoint, and full/diff boundaries';
--#STEP: sp_BlitzBackups local msdb RPO gaps, drill-down queries, and names (#4498, #4504, #4508)
/* The time since the last backup only counts for local msdb history, so this edits the backup times of its own
   databases in msdb. A copy of the installed procedure saves its results and uses a fixed clock; nothing else changes. */
IF EXISTS (SELECT 1 FROM sys.databases WHERE name LIKE N'FRKMsdb%') OR EXISTS (SELECT 1 FROM msdb.dbo.backupset WHERE database_name LIKE N'FRKMsdb%')
    THROW 51000, 'Local msdb fixture already exists.', 1;
CREATE TABLE #Clock(FixedNow datetime);
CREATE TABLE #Failures(Id int IDENTITY, Failure nvarchar(1000));
CREATE TABLE #Results(database_name nvarchar(128), RPOMinutes decimal(18,1), ClosingId int, ClosingTime datetime, PriorId int, PriorTime datetime,
    RPOQuery xml, RTOMinutes decimal(18,1), RTOQuery xml);
CREATE TABLE #WarningResults(DatabaseName nvarchar(128), Finding nvarchar(200), Warning nvarchar(4000));
/* Gaps in seconds: between the two backups (NULL = only one backup), and since the last one. */
CREATE TABLE #Gaps(database_name nvarchar(128), ClosedGap int, OpenGap int, OpenGapWins bit, ExpectedMinutes decimal(18,1));
INSERT #Gaps VALUES
    (N'FRKMsdbOpen',   36000, 180000, 1, 3000.0),
    (N'FRKMsdbClosed', 36000,   7200, 0,  600.0),
    (N'FRKMsdbEqual',    602,    602, 0,   10.0),
    (N'FRKMsdbLess',     602,    601, 0,   10.0), /* the same once rounded to 0.1 minute */
    (N'FRKMsdbMore',     602,    603, 1,   10.1),
    (N'FRKMsdbNew',     NULL,      0, 1,    0.0);
DECLARE @Chain sysname = N'FRKMsdb O''Brien ' + NCHAR(1046) + NCHAR(38634), @Name sysname, @ClosedGap int, @Sql nvarchar(max), @Definition nvarchar(max),
        @Root nvarchar(512) = CONVERT(nvarchar(400), SERVERPROPERTY('InstanceDefaultDataPath')), @Separator nchar(1), @File nvarchar(512),
        @Query nvarchar(max), @Id int, @Failure nvarchar(1000), @DeleteBefore datetime = DATEADD(day, 1, GETDATE());
SET @Separator = CASE WHEN CHARINDEX(N'/', @Root) > 0 THEN N'/' ELSE N'\' END;
IF RIGHT(@Root, 1) <> @Separator SET @Root += @Separator;
SET @Root += N'FRKMsdb_' + REPLACE(CONVERT(nvarchar(36), NEWID()), N'-', N'') + @Separator;

BEGIN TRY
    EXEC master.dbo.xp_create_subdir @Root;
    /* Databases for the gap cases. They're backed up to NUL, so they can't have a restore estimate. */
    DECLARE GapDatabases CURSOR LOCAL STATIC FOR SELECT database_name, ClosedGap FROM #Gaps;
    OPEN GapDatabases;
    FETCH NEXT FROM GapDatabases INTO @Name, @ClosedGap;
    WHILE @@FETCH_STATUS = 0
    BEGIN
        SET @Sql = N'CREATE DATABASE ' + QUOTENAME(@Name) + N'; BACKUP DATABASE ' + QUOTENAME(@Name) + N' TO DISK=N''NUL'';'
            + CASE WHEN @ClosedGap IS NULL THEN N'' ELSE N' BACKUP DATABASE ' + QUOTENAME(@Name) + N' TO DISK=N''NUL'';' END;
        EXEC(@Sql);
        FETCH NEXT FROM GapDatabases INTO @Name, @ClosedGap;
    END;
    /* A full, a differential, and three logs. The regular log covers everything in the copy-only log before it. */
    SET @Sql = N'CREATE DATABASE ' + QUOTENAME(@Chain) + N';';
    EXEC(@Sql);
    SET @Sql = REPLACE(N'ALTER DATABASE {db} SET RECOVERY FULL; CREATE TABLE {db}.dbo.Proof(Id int);
        SET @File = @Root + N''full.bak'';     BACKUP DATABASE {db} TO DISK = @File WITH INIT;               INSERT {db}.dbo.Proof VALUES(1);
        SET @File = @Root + N''diff.bak'';     BACKUP DATABASE {db} TO DISK = @File WITH INIT, DIFFERENTIAL; INSERT {db}.dbo.Proof VALUES(2);
        SET @File = @Root + N''copy.trn'';     BACKUP LOG {db} TO DISK = @File WITH INIT, COPY_ONLY;         INSERT {db}.dbo.Proof VALUES(3);
        SET @File = @Root + N''regular.trn'';  BACKUP LOG {db} TO DISK = @File WITH INIT;                    INSERT {db}.dbo.Proof VALUES(4);
        SET @File = @Root + N''endpoint.trn''; BACKUP LOG {db} TO DISK = @File WITH INIT;', N'{db}', QUOTENAME(@Chain));
    EXEC sys.sp_executesql @Sql, N'@Root nvarchar(512), @File nvarchar(512)', @Root, NULL;

    INSERT #Clock VALUES(DATEADD(second, DATEDIFF(second, '20200101', GETDATE()), '20200101'));
    UPDATE b SET backup_start_date = t.FinishTime, backup_finish_date = t.FinishTime
    FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY database_name ORDER BY backup_set_id DESC) AS FromLast FROM msdb.dbo.backupset) AS b
    JOIN #Gaps AS g ON g.database_name = b.database_name
    CROSS APPLY (SELECT DATEADD(second, -g.OpenGap - CASE b.FromLast WHEN 1 THEN 0 ELSE g.ClosedGap END, FixedNow) AS FinishTime FROM #Clock) AS t;
    /* Minutes ago: the worst gap is from the full to the differential, and the endpoint log is outside that query's two-hour margin. */
    UPDATE b SET backup_start_date = t.FinishTime, backup_finish_date = t.FinishTime
    FROM (SELECT *, ROW_NUMBER() OVER (ORDER BY backup_set_id) AS StepNumber FROM msdb.dbo.backupset WHERE database_name = @Chain) AS b
    CROSS APPLY (SELECT DATEADD(minute, -CHOOSE(b.StepNumber, 600, 240, 200, 180, 60), FixedNow) AS FinishTime FROM #Clock) AS t;
    DECLARE @Full int, @Diff int, @Copy int, @Regular int, @Endpoint int;
    SELECT @Full = MAX(CASE StepNumber WHEN 1 THEN backup_set_id END), @Diff = MAX(CASE StepNumber WHEN 2 THEN backup_set_id END),
           @Copy = MAX(CASE StepNumber WHEN 3 THEN backup_set_id END), @Regular = MAX(CASE StepNumber WHEN 4 THEN backup_set_id END),
           @Endpoint = MAX(CASE StepNumber WHEN 5 THEN backup_set_id END)
    FROM (SELECT backup_set_id, ROW_NUMBER() OVER (ORDER BY backup_set_id) AS StepNumber FROM msdb.dbo.backupset WHERE database_name = @Chain) AS b;
    IF @Endpoint IS NULL THROW 51000, 'the backup chain is incomplete.', 1;

    SELECT @Definition = REPLACE(definition, N'ALTER PROCEDURE', N'CREATE PROCEDURE') FROM sys.sql_modules WHERE object_id = OBJECT_ID(N'dbo.sp_BlitzBackups');
    IF CHARINDEX(N'lb.backup_finish_date, GETDATE())', @Definition) = 0
       OR CHARINDEX(N'DROP TABLE #Backups, #Warnings, #Recoverability, #RTORecoveryPoints', @Definition) = 0
        THROW 51000, 'cannot find where to set the clock or save the results in the procedure.', 1;
    SET @Definition = REPLACE(@Definition, N'lb.backup_finish_date, GETDATE())', N'lb.backup_finish_date, (SELECT FixedNow FROM #Clock))');
    SET @Definition = REPLACE(@Definition, N'DROP TABLE #Backups, #Warnings, #Recoverability, #RTORecoveryPoints',
        N'INSERT #Results SELECT database_name, RPOWorstCaseMinutes, RPOWorstCaseBackupSetID, RPOWorstCaseBackupSetFinishTime, RPOWorstCaseBackupSetIDPrior,
              RPOWorstCaseBackupSetPriorFinishTime, RPOWorstCaseMoreInfoQuery, RTOWorstCaseMinutes, RTOWorstCaseMoreInfoQuery FROM #Backups;
          INSERT #WarningResults SELECT DatabaseName, Finding, Warning FROM #Warnings;
          DROP TABLE #Backups, #Warnings, #Recoverability, #RTORecoveryPoints');
    CREATE DATABASE FRKMsdbTools;
    EXEC FRKMsdbTools.sys.sp_executesql @Definition;
    EXEC FRKMsdbTools.dbo.sp_BlitzBackups;

    /* #4508: which gap wins, and which backups it reports */
    INSERT #Failures
    SELECT CONCAT(N'#4508 ', g.database_name, N': minutes ', r.RPOMinutes, N', closing ID ', r.ClosingId, N', prior ID ', r.PriorId,
        N'; expected minutes ', g.ExpectedMinutes, N', closing ID ', e.ClosingId, N', prior ID ', e.PriorId)
    FROM #Gaps AS g
    CROSS APPLY (SELECT MIN(backup_set_id) AS FirstId, MAX(backup_set_id) AS LastId, MIN(backup_finish_date) AS FirstTime, MAX(backup_finish_date) AS LastTime
                 FROM msdb.dbo.backupset WHERE database_name = g.database_name) AS b
    CROSS APPLY (SELECT CASE g.OpenGapWins WHEN 0 THEN b.LastId END AS ClosingId, CASE g.OpenGapWins WHEN 0 THEN b.LastTime END AS ClosingTime,
                        CASE g.OpenGapWins WHEN 1 THEN b.LastId ELSE b.FirstId END AS PriorId, CASE g.OpenGapWins WHEN 1 THEN b.LastTime ELSE b.FirstTime END AS PriorTime) AS e
    LEFT JOIN #Results AS r ON r.database_name = g.database_name
    WHERE NOT EXISTS (SELECT r.RPOMinutes, r.ClosingId, r.ClosingTime, r.PriorId, r.PriorTime
                      INTERSECT SELECT g.ExpectedMinutes, e.ClosingId, e.ClosingTime, e.PriorId, e.PriorTime);

    /* #4504: no restore estimate means no restore query */
    INSERT #Failures
    SELECT CONCAT(N'#4504 ', g.database_name, N' was only backed up to NUL, but has a restore estimate or query, or no warning.')
    FROM #Gaps AS g JOIN #Results AS r ON r.database_name = g.database_name
    WHERE r.RTOMinutes IS NOT NULL OR r.RTOQuery IS NOT NULL
       OR NOT EXISTS (SELECT 1 FROM #WarningResults AS w WHERE w.DatabaseName = g.database_name AND w.Finding = N'RTO estimate unavailable');

    /* #4498: warnings keep the whole name */
    IF NOT EXISTS (SELECT 1 FROM #WarningResults WHERE DatabaseName = @Chain AND CHARINDEX(QUOTENAME(@Chain) COLLATE Latin1_General_BIN2, Warning) > 0)
       OR EXISTS (SELECT 1 FROM #WarningResults WHERE Warning LIKE N'%FRKMsdb O''Brien [?]%')
        INSERT #Failures VALUES(N'#4498 no warning has the full database name, or one has question marks in it.');

    /* #4498, #4504, #4508: run the drill-down queries and check exactly which backups they return. UNION ALL leaves out the identity property. */
    SELECT * INTO #Returned FROM (SELECT * FROM msdb.dbo.backupset WHERE 1 = 0 UNION ALL SELECT * FROM msdb.dbo.backupset WHERE 1 = 0) AS b;
    CREATE TABLE #ExpectedIds(QueryName nvarchar(200), backup_set_id int);
    INSERT #ExpectedIds
    SELECT N'#4498 gap query, name with an apostrophe and Unicode', v.Id FROM (VALUES(@Full),(@Diff),(@Copy),(@Regular)) AS v(Id)
    UNION ALL SELECT N'#4504 restore query, name with an apostrophe and Unicode', v.Id FROM (VALUES(@Full),(@Diff),(@Regular),(@Endpoint)) AS v(Id)
    UNION ALL SELECT N'#4508 gap query, open gap', MAX(backup_set_id) FROM msdb.dbo.backupset WHERE database_name = N'FRKMsdbOpen';
    DECLARE Queries CURSOR LOCAL STATIC FOR
    SELECT q.QueryName, q.QueryXml.value(N'(/processing-instruction())[1]', N'nvarchar(max)')
    FROM (SELECT N'#4498 gap query, name with an apostrophe and Unicode' AS QueryName, RPOQuery AS QueryXml FROM #Results WHERE database_name = @Chain
          UNION ALL SELECT N'#4504 restore query, name with an apostrophe and Unicode', RTOQuery FROM #Results WHERE database_name = @Chain
          UNION ALL SELECT N'#4508 gap query, open gap', RPOQuery FROM #Results WHERE database_name = N'FRKMsdbOpen') AS q;
    DECLARE @QueryName nvarchar(200), @QueriesRun int = 0;
    OPEN Queries;
    FETCH NEXT FROM Queries INTO @QueryName, @Query;
    WHILE @@FETCH_STATUS = 0
    BEGIN
        DELETE #Returned;
        BEGIN TRY
            INSERT #Returned EXEC(@Query);
            IF EXISTS (SELECT backup_set_id FROM #ExpectedIds WHERE QueryName = @QueryName EXCEPT SELECT backup_set_id FROM #Returned)
               OR EXISTS (SELECT backup_set_id FROM #Returned EXCEPT SELECT backup_set_id FROM #ExpectedIds WHERE QueryName = @QueryName)
                INSERT #Failures VALUES(@QueryName + N' did not return exactly the expected backups.');
        END TRY
        BEGIN CATCH
            INSERT #Failures VALUES(@QueryName + N' failed: ' + LEFT(ERROR_MESSAGE(), 500));
        END CATCH;
        SET @QueriesRun += 1;
        FETCH NEXT FROM Queries INTO @QueryName, @Query;
    END;
    IF @QueriesRun <> 3 INSERT #Failures VALUES(CONCAT(N'Expected to run 3 drill-down queries, ran ', @QueriesRun, N'.'));
END TRY
BEGIN CATCH
    INSERT #Failures VALUES(N'Fixture: ' + LEFT(ERROR_MESSAGE(), 500));
END CATCH;

SET @Sql = N'';
SELECT @Sql += N'DROP DATABASE ' + QUOTENAME(name) + N';' FROM sys.databases WHERE name LIKE N'FRKMsdb%';
SELECT @Sql += N'EXEC msdb.dbo.sp_delete_database_backuphistory N''' + REPLACE(database_name, N'''', N'''''') + N''';'
FROM (SELECT DISTINCT database_name FROM msdb.dbo.backupset WHERE database_name LIKE N'FRKMsdb%') AS b;
EXEC(@Sql);
EXEC master.dbo.xp_delete_file 0, @Root, N'bak', @DeleteBefore;
EXEC master.dbo.xp_delete_file 0, @Root, N'trn', @DeleteBefore;

/* One error per failure, because sqlcmd cuts long messages. */
SET @Id = 1;
WHILE @Id <= (SELECT MAX(Id) FROM #Failures)
BEGIN
    SELECT @Failure = Failure FROM #Failures WHERE Id = @Id;
    RAISERROR(N'%s', 16, 1, @Failure);
    SET @Id += 1;
END;

--#STEP: output identifiers preserve quotes Unicode and brackets
IF DB_ID(N'FRK''雪]Output') IS NOT NULL THROW 51000,'Quoted output fixture exists.',1;
EXEC(N'CREATE DATABASE [FRK''雪]]Output];');
GO
EXEC [FRK'雪]]Output].sys.sp_executesql N'CREATE SCHEMA [Schema''雪]]];';
EXEC [FRK'雪]]Output].sys.sp_executesql N'CREATE TABLE dbo.DeadlockInput(EventData xml);';
INSERT [FRK'雪]]Output].dbo.DeadlockInput VALUES(N'<event name="xml_deadlock_report" package="sqlserver" timestamp="2026-09-12T00:45:02.719Z"><data name="xml_report"><type name="xml" package="package0" /><value><deadlock><victim-list><victimProcess id="processc959084e8" /></victim-list><process-list><process id="processc959084e8" taskpriority="0" logused="240" waitresource="KEY: 5:72057594047496192 (8194443284a0)" waittime="4236" ownerId="557637" transactionname="user_transaction" lasttranstarted="2026-09-12T00:44:56.473" XDES="0xca8500470" lockMode="X" schedulerid="7" kpid="920" status="suspended" spid="68" sbid="0" ecid="0" priority="0" trancount="2" lastbatchstarted="2026-09-12T00:44:56.470" lastbatchcompleted="2026-09-12T00:44:56.473" lastattention="1900-01-01T00:00:00.473" clientapp="sqlcmd" hostname="FRKSmokeHost" hostpid="1" loginname="FRKSmokeLogin" isolationlevel="read committed (2)" xactid="557637" currentdb="5" currentdbname="FRKSmokeTest" lockTimeout="4294967295" clientoption1="671088672" clientoption2="128056"><executionStack><frame>UPDATE dbo.FRKFixture SET Value=1;</frame><frame>UPDATE dbo.FRKFixture SET Value=1;</frame></executionStack><inputbuf>UPDATE dbo.FRKFixture SET Value=1;</inputbuf></process><process id="processc80078ca8" taskpriority="0" logused="240" waitresource="KEY: 5:72057594047496192 (61a06abd401c)" waittime="4240" ownerId="557640" transactionname="user_transaction" lasttranstarted="2026-09-12T00:44:56.473" XDES="0xca2604470" lockMode="X" schedulerid="1" kpid="620" status="suspended" spid="69" sbid="0" ecid="0" priority="0" trancount="2" lastbatchstarted="2026-09-12T00:44:56.470" lastbatchcompleted="2026-09-12T00:44:56.473" lastattention="1900-01-01T00:00:00.473" clientapp="sqlcmd" hostname="FRKSmokeHost" hostpid="1" loginname="FRKSmokeLogin" isolationlevel="read committed (2)" xactid="557640" currentdb="5" currentdbname="FRKSmokeTest" lockTimeout="4294967295" clientoption1="671088672" clientoption2="128056"><executionStack><frame>UPDATE dbo.FRKFixture SET Value=1;</frame><frame>UPDATE dbo.FRKFixture SET Value=1;</frame></executionStack><inputbuf>UPDATE dbo.FRKFixture SET Value=1;</inputbuf></process></process-list><resource-list><keylock hobtid="72057594047496192" dbid="5" objectname="FRKSmokeTest.dbo.CodexLockFixture" indexname="PK__CodexLoc__3214EC0793D77C34" id="lockc88628c00" mode="X" associatedObjectId="72057594047496192"><owner-list><owner id="processc80078ca8" mode="X" /></owner-list><waiter-list><waiter id="processc959084e8" mode="X" requestType="wait" /></waiter-list></keylock><keylock hobtid="72057594047496192" dbid="5" objectname="FRKSmokeTest.dbo.CodexLockFixture" indexname="PK__CodexLoc__3214EC0793D77C34" id="lockc9f6c9f00" mode="X" associatedObjectId="72057594047496192"><owner-list><owner id="processc959084e8" mode="X" /></owner-list><waiter-list><waiter id="processc80078ca8" mode="X" requestType="wait" /></waiter-list></keylock></resource-list></deadlock></value></data></event>');
GO
/* sp_Blitz: create, reuse, and append. */
EXEC master.dbo.sp_Blitz @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_Blitz''雪]',@CheckUserDatabaseObjects=0;
DECLARE @OriginalID int=OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_Blitz''雪]]]'), @Rows bigint=(SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_Blitz'雪]]]);
IF @OriginalID IS NULL THROW 51000,'Quoted output table was not created.',1;
IF @Rows=0 THROW 51000,'Quoted output is unexpectedly empty.',1;
EXEC master.dbo.sp_Blitz @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_Blitz''雪]',@CheckUserDatabaseObjects=0;
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_Blitz''雪]]]')<>@OriginalID THROW 51000,'Quoted output table was replaced.',1;
IF (SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_Blitz'雪]]])<=@Rows THROW 51000,'Quoted output did not append.',1;
PRINT 'sp_Blitz quoted output passed';
GO
/* sp_BlitzCache: create, reuse, and append. */
EXEC master.dbo.sp_BlitzCache @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzCache''雪]',@Top=1,@SkipAnalysis=1,@IgnoreSystemDBs=0;
DECLARE @OriginalID int=OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzCache''雪]]]'), @Rows bigint=(SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzCache'雪]]]);
IF @OriginalID IS NULL THROW 51000,'Quoted output table was not created.',1;
IF @Rows=0 THROW 51000,'Quoted output is unexpectedly empty.',1;
EXEC master.dbo.sp_BlitzCache @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzCache''雪]',@Top=1,@SkipAnalysis=1,@IgnoreSystemDBs=0;
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzCache''雪]]]')<>@OriginalID THROW 51000,'Quoted output table was replaced.',1;
IF (SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzCache'雪]]])<=@Rows THROW 51000,'Quoted output did not append.',1;
PRINT 'sp_BlitzCache quoted output passed';
GO
/* sp_BlitzFirst: create, reuse, and append. */
EXEC master.dbo.sp_BlitzFirst @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzFirst''雪]',@Seconds=1,@OutputTableNameFileStats=N'Files''雪]',@OutputTableNamePerfmonStats=N'Perfmon''雪]',@OutputTableNameWaitStats=N'Waits''雪]';
DECLARE @OriginalID int=OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzFirst''雪]]]'), @Rows bigint=(SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzFirst'雪]]]);
IF @OriginalID IS NULL THROW 51000,'Quoted output table was not created.',1;
EXEC master.dbo.sp_BlitzFirst @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzFirst''雪]',@Seconds=1,@OutputTableNameFileStats=N'Files''雪]',@OutputTableNamePerfmonStats=N'Perfmon''雪]',@OutputTableNameWaitStats=N'Waits''雪]';
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzFirst''雪]]]')<>@OriginalID THROW 51000,'Quoted output table was replaced.',1;
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[Files''雪]]_Deltas]') IS NULL OR NOT EXISTS(SELECT 1 FROM [FRK'雪]]Output].[Schema'雪]]].[Files'雪]]]) THROW 51000,'Quoted history output or delta view missing.',1;
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[Perfmon''雪]]_Deltas]') IS NULL OR NOT EXISTS(SELECT 1 FROM [FRK'雪]]Output].[Schema'雪]]].[Perfmon'雪]]]) THROW 51000,'Quoted history output or delta view missing.',1;
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[Waits''雪]]_Deltas]') IS NULL OR NOT EXISTS(SELECT 1 FROM [FRK'雪]]Output].[Schema'雪]]].[Waits'雪]]]) THROW 51000,'Quoted history output or delta view missing.',1;
EXEC master.dbo.sp_BlitzFirst @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzFirst''雪]',@LogMessage=N'quoted history & <plain text>';
DECLARE @AsOf datetimeoffset=SYSDATETIMEOFFSET();
EXEC master.dbo.sp_BlitzFirst @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzFirst''雪]',@AsOf=@AsOf;
PRINT 'sp_BlitzFirst quoted output passed';
GO
/* sp_BlitzIndex: create, reuse, and append.
   Its initial PARSENAME normalization removes delimiters before the later
   QUOTENAME call. Delimiters are required here to preserve the literal ]. */
EXEC master.dbo.sp_BlitzIndex @OutputDatabaseName=N'[FRK''雪]]Output]',@OutputSchemaName=N'[Schema''雪]]]',@OutputTableName=N'[sp_BlitzIndex''雪]]]',@DatabaseName=N'FRKSmokeTest',@Mode=2;
DECLARE @OriginalID int=OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzIndex''雪]]]'), @Rows bigint=(SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzIndex'雪]]]);
IF @OriginalID IS NULL THROW 51000,'Quoted output table was not created.',1;
IF @Rows=0 THROW 51000,'Quoted output is unexpectedly empty.',1;
EXEC master.dbo.sp_BlitzIndex @OutputDatabaseName=N'[FRK''雪]]Output]',@OutputSchemaName=N'[Schema''雪]]]',@OutputTableName=N'[sp_BlitzIndex''雪]]]',@DatabaseName=N'FRKSmokeTest',@Mode=2;
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzIndex''雪]]]')<>@OriginalID THROW 51000,'Quoted output table was replaced.',1;
IF (SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzIndex'雪]]])<=@Rows THROW 51000,'Quoted output did not append.',1;
PRINT 'sp_BlitzIndex quoted output passed';
GO
/* sp_BlitzWho: create, reuse, and append. */
EXEC master.dbo.sp_BlitzWho @OutputDatabaseName=N'[FRK''雪]]Output]',@OutputSchemaName=N'[Schema''雪]]]',@OutputTableName=N'[sp_BlitzWho''雪]]]',@ShowSleepingSPIDs=1;
DECLARE @OriginalID int=OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzWho''雪]]]'), @Rows bigint=(SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzWho'雪]]]);
IF @OriginalID IS NULL THROW 51000,'Quoted output table was not created.',1;
EXEC master.dbo.sp_BlitzWho @OutputDatabaseName=N'[FRK''雪]]Output]',@OutputSchemaName=N'[Schema''雪]]]',@OutputTableName=N'[sp_BlitzWho''雪]]]',@ShowSleepingSPIDs=1;
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzWho''雪]]]')<>@OriginalID THROW 51000,'Quoted output table was replaced.',1;
PRINT 'sp_BlitzWho quoted output passed';
GO
/* sp_kill: create, reuse, and append. */
EXEC master.dbo.sp_kill @OutputDatabaseName=N'[FRK''雪]]Output]',@OutputSchemaName=N'[Schema''雪]]]',@OutputTableName=N'[sp_kill''雪]]]',@ExecuteKills='N';
DECLARE @OriginalID int=OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_kill''雪]]]'), @Rows bigint=(SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_kill'雪]]]);
IF @OriginalID IS NULL THROW 51000,'Quoted output table was not created.',1;
EXEC master.dbo.sp_kill @OutputDatabaseName=N'[FRK''雪]]Output]',@OutputSchemaName=N'[Schema''雪]]]',@OutputTableName=N'[sp_kill''雪]]]',@ExecuteKills='N';
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_kill''雪]]]')<>@OriginalID THROW 51000,'Quoted output table was replaced.',1;
PRINT 'sp_kill quoted output passed';
GO
/* sp_BlitzLock: create, reuse, and append.
   The XML fixture is dated 2026-09-12. Use a fixed window with timezone
   margin so it cannot age out of the default last-seven-days filter. */
EXEC master.dbo.sp_BlitzLock @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzLock''雪]',@TargetDatabaseName=N'FRK''雪]Output',@TargetTableName=N'DeadlockInput',@TargetColumnName=N'EventData',@StartDate='20260911',@EndDate='20260914';
DECLARE @OriginalID int=OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzLock''雪]]]'), @Rows bigint=(SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzLock'雪]]]);
IF @OriginalID IS NULL THROW 51000,'Quoted output table was not created.',1;
IF @Rows=0 THROW 51000,'Quoted output is unexpectedly empty.',1;
IF (SELECT COUNT(DISTINCT spid) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzLock'雪]]])<>2 THROW 51000,'Quoted deadlock output lost a participant.',1;
EXEC master.dbo.sp_BlitzLock @OutputDatabaseName=N'FRK''雪]Output',@OutputSchemaName=N'Schema''雪]',@OutputTableName=N'sp_BlitzLock''雪]',@TargetDatabaseName=N'FRK''雪]Output',@TargetTableName=N'DeadlockInput',@TargetColumnName=N'EventData',@StartDate='20260911',@EndDate='20260914';
IF OBJECT_ID(N'[FRK''雪]]Output].[Schema''雪]]].[sp_BlitzLock''雪]]]')<>@OriginalID THROW 51000,'Quoted output table was replaced.',1;
IF (SELECT COUNT_BIG(*) FROM [FRK'雪]]Output].[Schema'雪]]].[sp_BlitzLock'雪]]])<=@Rows THROW 51000,'Quoted output did not append.',1;
PRINT 'sp_BlitzLock quoted output passed';
GO
/* Remove only the synonyms created for this fixture. */
DECLARE @Cleanup nvarchar(max)=N'';
SELECT @Cleanup+=N'DROP SYNONYM '+QUOTENAME(SCHEMA_NAME(schema_id))+N'.'+QUOTENAME(name)+N';' FROM sys.synonyms WHERE PARSENAME(base_object_name,3)=N'FRK''雪]Output' AND schema_id=SCHEMA_ID(N'dbo') AND name IN(N'DeadLockTbl',N'DeadlockFindings');
EXEC(@Cleanup);
DROP DATABASE [FRK'雪]]Output];
PRINT 'All seven quoted output create/reuse cases passed';

--#STEP: quoted Unicode global temporary outputs
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_Blitz]') IS NOT NULL THROW 51000,'Global fixture already exists.',1;
EXEC master.dbo.sp_Blitz @OutputTableName=N'##FRK''雪]sp_Blitz',@CheckUserDatabaseObjects=0;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_Blitz]') IS NULL THROW 51000,'Quoted global output missing.',1;
EXEC master.dbo.sp_Blitz @OutputTableName=N'##FRK''雪]sp_Blitz',@CheckUserDatabaseObjects=0;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_Blitz]') IS NULL THROW 51000,'Quoted global output missing.',1;
DROP TABLE [##FRK'雪]]sp_Blitz];
PRINT 'sp_Blitz quoted global outputs passed';
GO
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzCache]') IS NOT NULL THROW 51000,'Global fixture already exists.',1;
EXEC master.dbo.sp_BlitzCache @OutputTableName=N'##FRK''雪]sp_BlitzCache',@Top=1,@SkipAnalysis=1,@IgnoreSystemDBs=0;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzCache]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF NOT EXISTS(SELECT 1 FROM [##FRK'雪]]sp_BlitzCache]) THROW 51000,'Quoted global output is empty.',1;
EXEC master.dbo.sp_BlitzCache @OutputTableName=N'##FRK''雪]sp_BlitzCache',@Top=1,@SkipAnalysis=1,@IgnoreSystemDBs=0;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzCache]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF NOT EXISTS(SELECT 1 FROM [##FRK'雪]]sp_BlitzCache]) THROW 51000,'Quoted global output is empty.',1;
DROP TABLE [##FRK'雪]]sp_BlitzCache];
PRINT 'sp_BlitzCache quoted global outputs passed';
GO
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzIndex]') IS NOT NULL THROW 51000,'Global fixture already exists.',1;
EXEC master.dbo.sp_BlitzIndex @OutputTableName=N'[##FRK''雪]]sp_BlitzIndex]',@DatabaseName=N'FRKSmokeTest',@Mode=2,@OutputDatabaseName=N'tempdb',@OutputSchemaName=N'dbo';
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzIndex]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF NOT EXISTS(SELECT 1 FROM [##FRK'雪]]sp_BlitzIndex]) THROW 51000,'Quoted global output is empty.',1;
EXEC master.dbo.sp_BlitzIndex @OutputTableName=N'[##FRK''雪]]sp_BlitzIndex]',@DatabaseName=N'FRKSmokeTest',@Mode=2,@OutputDatabaseName=N'tempdb',@OutputSchemaName=N'dbo';
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzIndex]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF NOT EXISTS(SELECT 1 FROM [##FRK'雪]]sp_BlitzIndex]) THROW 51000,'Quoted global output is empty.',1;
DROP TABLE [##FRK'雪]]sp_BlitzIndex];
PRINT 'sp_BlitzIndex quoted global outputs passed';
GO
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzFirst]') IS NOT NULL THROW 51000,'Global fixture already exists.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]FileStats]') IS NOT NULL THROW 51000,'Global fixture already exists.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]PerfmonStats]') IS NOT NULL THROW 51000,'Global fixture already exists.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]WaitStats]') IS NOT NULL THROW 51000,'Global fixture already exists.',1;
EXEC master.dbo.sp_BlitzFirst @OutputTableName=N'##FRK''雪]sp_BlitzFirst',@Seconds=1,@OutputTableNameFileStats=N'##FRK''雪]FileStats',@OutputTableNamePerfmonStats=N'##FRK''雪]PerfmonStats',@OutputTableNameWaitStats=N'##FRK''雪]WaitStats';
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzFirst]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]FileStats]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]PerfmonStats]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]WaitStats]') IS NULL THROW 51000,'Quoted global output missing.',1;
EXEC master.dbo.sp_BlitzFirst @OutputTableName=N'##FRK''雪]sp_BlitzFirst',@Seconds=1,@OutputTableNameFileStats=N'##FRK''雪]FileStats',@OutputTableNamePerfmonStats=N'##FRK''雪]PerfmonStats',@OutputTableNameWaitStats=N'##FRK''雪]WaitStats';
IF OBJECT_ID(N'tempdb..[##FRK''雪]]sp_BlitzFirst]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]FileStats]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]PerfmonStats]') IS NULL THROW 51000,'Quoted global output missing.',1;
IF OBJECT_ID(N'tempdb..[##FRK''雪]]WaitStats]') IS NULL THROW 51000,'Quoted global output missing.',1;
DROP TABLE [##FRK'雪]]sp_BlitzFirst];
DROP TABLE [##FRK'雪]]FileStats];
DROP TABLE [##FRK'雪]]PerfmonStats];
DROP TABLE [##FRK'雪]]WaitStats];
PRINT 'sp_BlitzFirst quoted global outputs passed';
GO
