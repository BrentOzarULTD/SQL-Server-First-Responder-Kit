IF OBJECT_ID('dbo.sp_ineachdb') IS NULL
    EXEC ('CREATE PROCEDURE dbo.sp_ineachdb AS RETURN 0')
GO

ALTER PROCEDURE [dbo].[sp_ineachdb]
  -- mssqltips.com/sqlservertip/5694/execute-a-command-in-the-context-of-each-database-in-sql-server--part-2/
  @command              nvarchar(max) = NULL,
  @replace_character    nchar(1)      = N'?',
  @print_dbname         bit = 0,
  @select_dbname        bit = 0, 
  @print_command        bit = 0, 
  @print_command_only   bit = 0,
  @suppress_quotename   bit = 0, -- use with caution
  @system_only          bit = 0,
  @user_only            bit = 0,
  @name_pattern         nvarchar(300)  = N'%', 
  @database_list        nvarchar(max)  = NULL,
  @exclude_pattern      nvarchar(300)  = NULL,
  @exclude_list         nvarchar(max)  = NULL,
  @recovery_model_desc  nvarchar(120)  = NULL,
  @compatibility_level  tinyint        = NULL,
  @state_desc           nvarchar(120)  = N'ONLINE',
  @is_read_only         bit = 0,
  @is_auto_close_on     bit = NULL,
  @is_auto_shrink_on    bit = NULL,
  @is_broker_enabled    bit = NULL,
  @user_access          nvarchar(128)  = NULL, 
  @Help                 bit = 0,
  @Version              varchar(30)    = NULL OUTPUT,
  @VersionDate          datetime       = NULL OUTPUT,
  @VersionCheckMode     bit            = 0,
  @is_ag_writeable_copy bit            = 0,
  @is_query_store_on	bit            = NULL,
  @database_order       nvarchar(10)   = NULL -- DEFAULT = ID order, NAME = alphabetical order
-- WITH EXECUTE AS OWNER – maybe not a great idea, depending on the security of your system
AS
BEGIN
  SET NOCOUNT ON;
  SET STATISTICS XML OFF;

  SELECT @Version = '8.35', @VersionDate = '20261114';
  
  IF(@VersionCheckMode = 1)
  BEGIN
	RETURN;
  END;
  
  IF @Help = 1

	BEGIN
	
		PRINT '
		/*
			sp_ineachdb from http://FirstResponderKit.org
			
			This script will execute a command against multiple databases.
		
			To learn more, visit http://FirstResponderKit.org where you can download new
			versions for free, watch training videos on how it works, get more info on
			the findings, contribute your own code, and more.
		
			Known limitations of this version:
			 - Only Microsoft-supported versions of SQL Server. Sorry, 2005 and 2000.
			 - Tastes awful with marmite.
		
			Unknown limitations of this version:
			 - None.  (If we knew them, they would be known. Duh.)
		
		     Changes - for the full list of improvements and fixes in this version, see:
		     https://github.com/BrentOzarULTD/SQL-Server-First-Responder-Kit/
		
		    MIT License
			
			Copyright (c) Brent Ozar Unlimited
		
			Permission is hereby granted, free of charge, to any person obtaining a copy
			of this software and associated documentation files (the "Software"), to deal
			in the Software without restriction, including without limitation the rights
			to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
			copies of the Software, and to permit persons to whom the Software is
			furnished to do so, subject to the following conditions:
		
			The above copyright notice and this permission notice shall be included in all
			copies or substantial portions of the Software.
		
			THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
			IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
			FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
			AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
			LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
			OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
			SOFTWARE.
		
		*/
		';
		
		RETURN -1;
	END

  DECLARE @exec   nvarchar(276),
          @sx     nvarchar(18) = N'.sys.sp_executesql',
          @db     sysname,
          @dbq    nvarchar(258),
          @cmd    nvarchar(max),
          @thisdb nvarchar(258),
          @cr     char(2) = CHAR(13) + CHAR(10),
		  @SQLVersion	AS tinyint = (@@microsoftversion / 0x1000000) & 0xff,	     -- Stores the SQL Server Version Number(8(2000),9(2005),10(2008 & 2008R2),11(2012),12(2014),13(2016),14(2017),15(2019)
		  @ServerName	AS sysname = CONVERT(sysname, SERVERPROPERTY('ServerName')), -- Stores the SQL Server Instance name.
		  @NoSpaces nvarchar(20) = N'%[^' + CHAR(9) + CHAR(32) + CHAR(10) + CHAR(13) + N']%', --Pattern for PATINDEX
		  @IsAzureSqlDb bit = CASE WHEN CONVERT(int, SERVERPROPERTY('EngineEdition')) = 5 THEN 1 ELSE 0 END;

  /* Azure SQL DB forbids cross-database calls and 3-part names. Rewrite the
     incoming @command so sp_MSforeachdb-style inputs work unchanged:
       - strip USE [?]; / USE ?; variants (can't change database context)
       - collapse [?].schema.object / ?.schema.object to schema.object
     Force CI collation so USE/Use/use all match regardless of server collation. */
  IF @IsAzureSqlDb = 1 AND @command IS NOT NULL
  BEGIN
    DECLARE @rc nvarchar(10) = @replace_character;

    SET @command = REPLACE(@command COLLATE SQL_Latin1_General_CP1_CI_AS, N'USE [' + @rc + N'];', N'');
    SET @command = REPLACE(@command COLLATE SQL_Latin1_General_CP1_CI_AS, N'USE [' + @rc + N']',  N'');
    SET @command = REPLACE(@command COLLATE SQL_Latin1_General_CP1_CI_AS, N'USE '  + @rc + N';',  N'');
    SET @command = REPLACE(@command COLLATE SQL_Latin1_General_CP1_CI_AS, N'USE '  + @rc,         N'');

    /* Bracketed form first — otherwise '?.' would turn '[?].' into '[]'. */
    SET @command = REPLACE(@command COLLATE SQL_Latin1_General_CP1_CI_AS, N'[' + @rc + N'].', N'');
    SET @command = REPLACE(@command COLLATE SQL_Latin1_General_CP1_CI_AS, @rc + N'.',         N'');
  END


  CREATE TABLE #ineachdb(id int, name nvarchar(512), is_distributor bit);


/*
  -- first, let's limit to only DBs the caller is interested in
  IF @database_list > N''
  -- comma-separated list of potentially valid/invalid/quoted/unquoted names
  BEGIN
    ;WITH n(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM n WHERE n <= LEN(@database_list)),
    names AS
    (
      SELECT name = LTRIM(RTRIM(PARSENAME(SUBSTRING(@database_list, n, 
        CHARINDEX(N',', @database_list + N',', n) - n), 1)))
      FROM n 
      WHERE SUBSTRING(N',' + @database_list, n, 1) = N','
    ) 
    INSERT #ineachdb(id,name,is_distributor) 
    SELECT d.database_id, d.name, d.is_distributor
      FROM sys.databases AS d
      WHERE EXISTS (SELECT 1 FROM names WHERE name = d.name)
      OPTION (MAXRECURSION 0);
  END
  ELSE
  BEGIN
    INSERT #ineachdb(id,name,is_distributor) SELECT database_id, name, is_distributor FROM sys.databases;
  END

  -- now delete any that have been explicitly excluded - exclude trumps include
  IF @exclude_list > N'' 
  -- comma-separated list of potentially valid/invalid/quoted/unquoted names
  BEGIN
    ;WITH n(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM n WHERE n <= LEN(@exclude_list)),
    names AS
    (
      SELECT name = LTRIM(RTRIM(PARSENAME(SUBSTRING(@exclude_list, n, 
        CHARINDEX(N',', @exclude_list + N',', n) - n), 1)))
      FROM n 
      WHERE SUBSTRING(N',' + @exclude_list, n, 1) = N','
    )
    DELETE d 
      FROM #ineachdb AS d
      INNER JOIN names
      ON names.name = d.name
      OPTION (MAXRECURSION 0);
  END
*/

/*
@database_list and @exclude_list are are processed at the same time
1)Read the list searching for a comma or [
2)If we find a comma, save the name
3)If we find a [, we begin to accumulate the result until we reach closing ], (jumping over escaped ]]).
4)Finally, tabs, line breaks and spaces are removed from unquoted names
*/
;WITH C
AS (SELECT V.SrcList
         , CAST('' AS nvarchar(MAX)) AS Name
         , V.DBList
         , 0 AS InBracket
         , 0 AS Quoted
    FROM (VALUES ('In', @database_list + ','), ('Out', @exclude_list + ',')) AS V (SrcList, DBList)
    UNION ALL
	SELECT C.SrcList									
--       , IIF(V.Found = '[', '', SUBSTRING(C.DBList, 1, V.Place - 1))/*remove initial [*/
         , CASE WHEN V.Found = '[' THEN '' ELSE SUBSTRING(C.DBList, 1, V.Place - 1)  END  /*remove initial [*/
         , STUFF(C.DBList, 1, V.Place, '')
--       , IIF(V.Found = '[', 1, 0)
		 ,Case WHEN V.Found = '[' THEN 1 ELSE 0 END
         , 0
    FROM C
        CROSS APPLY
    (   VALUES (PATINDEX('%[,[]%', C.DBList), SUBSTRING(C.DBList, PATINDEX('%[,[]%', C.DBList), 1))) AS V (Place, Found)
    WHERE C.DBList > ''
          AND C.InBracket = 0
    UNION ALL
    SELECT C.SrcList
--       , CONCAT(C.Name, SUBSTRING(C.DBList, 1, V.Place + W.DoubleBracket - 1)) /*Accumulates only one ] if escaped]] or none if end]*/ 
	     , ISNULL(C.Name,'') + ISNULL(SUBSTRING(C.DBList, 1, V.Place + W.DoubleBracket - 1),'') /*Accumulates only one ] if escaped]] or none if end]*/ 
         , STUFF(C.DBList, 1, V.Place + W.DoubleBracket, '')
         , W.DoubleBracket
         , 1
    FROM C
        CROSS APPLY (VALUES (CHARINDEX(']', C.DBList))) AS V (Place)
	--  CROSS APPLY (VALUES (IIF(SUBSTRING(C.DBList, V.Place + 1, 1) = ']', 1, 0))) AS W (DoubleBracket)
        CROSS APPLY (VALUES (CASE WHEN SUBSTRING(C.DBList, V.Place + 1, 1) = ']' THEN 1 ELSE 0 END)) AS W (DoubleBracket)							 				 
    WHERE C.DBList > ''
          AND C.InBracket = 1)
   , F
AS (SELECT C.SrcList
         , CASE WHEN C.Quoted = 0 THEN 
                SUBSTRING(C.Name, PATINDEX(@NoSpaces, Name), DATALENGTH (Name)/2 - PATINDEX(@NoSpaces, Name) - PATINDEX(@NoSpaces, REVERSE(Name))+2)
             ELSE C.Name END						   
 AS name
    FROM C
    WHERE C.InBracket = 0
          AND C.Name > '')																	 
INSERT #ineachdb(id,name,is_distributor)
SELECT d.database_id
     , d.name
     , d.is_distributor
FROM
(
  SELECT database_id, name, is_distributor
  FROM sys.databases
  WHERE @IsAzureSqlDb = 0
  UNION ALL
  /* Azure SQL DB can only execute commands in the current database. */
  SELECT DB_ID(), DB_NAME(), 0
  WHERE @IsAzureSqlDb = 1
) AS d
WHERE (   EXISTS (SELECT NULL FROM F WHERE F.name = d.name AND F.SrcList = 'In')
          OR @database_list IS NULL)
      AND NOT EXISTS (SELECT NULL FROM F WHERE F.name = d.name AND F.SrcList = 'Out')
OPTION (MAXRECURSION 0);

  -- next, let's delete any that *don't* match various criteria passed in
  DELETE dbs FROM #ineachdb AS dbs
  WHERE (@system_only = 1 AND (id NOT IN (1,2,3,4) AND is_distributor <> 1))
     OR (@user_only   = 1 AND (id     IN (1,2,3,4) OR  is_distributor =  1))
     OR name NOT LIKE @name_pattern
     OR name LIKE @exclude_pattern
     OR EXISTS
     (
       SELECT 1 
         FROM sys.databases AS d
         WHERE d.database_id = dbs.id
         AND NOT
         (
           recovery_model_desc     = COALESCE(@recovery_model_desc, recovery_model_desc)
           AND compatibility_level = COALESCE(@compatibility_level, compatibility_level)
           AND is_read_only        = COALESCE(@is_read_only,        is_read_only)
           AND is_auto_close_on    = COALESCE(@is_auto_close_on,    is_auto_close_on)
           AND is_auto_shrink_on   = COALESCE(@is_auto_shrink_on,   is_auto_shrink_on)
           AND is_broker_enabled   = COALESCE(@is_broker_enabled,   is_broker_enabled)
         )
     );

  -- delete any databases that don't match query store criteria
  IF @SQLVersion >= 13
  BEGIN
    DELETE dbs FROM #ineachdb AS dbs
	WHERE EXISTS
	 (
       SELECT 1 
         FROM sys.databases AS d
         WHERE d.database_id = dbs.id
         AND NOT
         (
           is_query_store_on   = COALESCE(@is_query_store_on,   is_query_store_on)
		   AND NOT (@is_query_store_on = 1 AND d.database_id = 3) OR (@is_query_store_on = 0 AND d.database_id = 3) -- Excluding the model database which shows QS enabled in SQL2022+
		 )
     );
  END
  
  -- if a user access is specified, remove any that are NOT in that state
  IF @user_access IN (N'SINGLE_USER', N'MULTI_USER', N'RESTRICTED_USER')
  BEGIN
    DELETE #ineachdb WHERE 
      CONVERT(nvarchar(128), DATABASEPROPERTYEX(name, 'UserAccess')) <> @user_access;
  END  

  -- finally, remove any that are not *fully* online or we can't access
  DELETE dbs FROM #ineachdb AS dbs
  WHERE EXISTS
  (
    SELECT 1 FROM sys.databases
      WHERE database_id = dbs.id
      AND
      ( 
        @state_desc = N'ONLINE' AND
        (
          [state] & 992 <> 0         -- inaccessible
          OR state_desc <> N'ONLINE' -- not online
          OR HAS_DBACCESS(name) = 0  -- don't have access
          OR DATABASEPROPERTYEX(name, 'Collation') IS NULL -- not fully online. See "status" here:
          -- https://docs.microsoft.com/en-us/sql/t-sql/functions/databasepropertyex-transact-sql
        )
        OR (@state_desc <> N'ONLINE' AND state_desc <> @state_desc)
      )
  );

  -- from Andy Mallon / First Responders Kit. Make sure that if we're an 
  -- AG secondary, we skip any database where allow connections is off
  IF @SQLVersion >= 11 AND 3 = (SELECT COUNT(*) FROM sys.all_objects WHERE name IN('availability_replicas','dm_hadr_availability_group_states','dm_hadr_database_replica_states'))
  BEGIN
    DELETE dbs FROM #ineachdb AS dbs
    WHERE EXISTS
          (
            SELECT 1 FROM sys.dm_hadr_database_replica_states AS drs 
              INNER JOIN sys.availability_replicas AS ar
              ON ar.replica_id = drs.replica_id
              INNER JOIN sys.dm_hadr_availability_group_states ags 
              ON ags.group_id = ar.group_id
              WHERE drs.database_id = dbs.id
              AND ar.secondary_role_allow_connections = 0
              AND ags.primary_replica <> @ServerName
          );
	/* Remove databases which are not the writeable copies in an AG. */
    IF @is_ag_writeable_copy = 1
    BEGIN
      DELETE dbs FROM #ineachdb AS dbs
      WHERE EXISTS
          (
          SELECT 1 FROM sys.dm_hadr_database_replica_states AS drs 
            INNER JOIN sys.availability_replicas AS ar
            ON ar.replica_id = drs.replica_id
            INNER JOIN sys.dm_hadr_availability_group_states AS ags 
            ON ags.group_id = ar.group_id
            WHERE drs.database_id = dbs.id
            AND drs.is_primary_replica <> 1
            AND ags.primary_replica <> @ServerName
          );
    END
  END

  -- Well, if we deleted them all...
  IF NOT EXISTS (SELECT 1 FROM #ineachdb)
  BEGIN
    RAISERROR(N'No databases to process.', 1, 0);
    RETURN;
  END

  -- ok, now, let's go through what we have left
  DECLARE dbs CURSOR LOCAL FAST_FORWARD
    FOR SELECT DB_NAME(id), QUOTENAME(DB_NAME(id))
    FROM #ineachdb
	ORDER BY
		CASE @database_order WHEN N'NAME' THEN name END ASC -- fall back to ID order
		, id ASC;

  OPEN dbs;

  FETCH NEXT FROM dbs INTO @db, @dbq;

  DECLARE @msg1 nvarchar(512) = N'Could not run against %s : %s.',
          @msg2 nvarchar(max);

  WHILE @@FETCH_STATUS <> -1
  BEGIN
    SET @thisdb = CASE WHEN @suppress_quotename = 1 THEN @db ELSE @dbq END;
    /* In USE [?] the name is an identifier. Bare placeholders still need literal escaping.
       Only scan the original command so a placeholder in a database name is never expanded again. */
    DECLARE @bracketed nchar(3) = N'[' + @replace_character + N']',
            @start int = 1,
            /* [?] is already bracketed, so swap the whole token for the quoted name in both quoting modes. */
            @pos int = CHARINDEX(N'[' + @replace_character + N']', @command),
            @literal nvarchar(516) = REPLACE(@thisdb,'''','''''');
    DECLARE @scan int, @depth int, @inside nvarchar(2), @one nchar(1), @two nchar(2);
    SELECT @scan = 1, @depth = 0, @inside = N''; /* reset for every database */
    SET @cmd = N'';
    WHILE @pos > 0
    BEGIN
      /* With default quoting, a [?] inside a string literal still needs apostrophes doubled. Only a name with an
         apostrophe is affected, so only then walk the command, skipping comments and quoted names, to see where we are. */
      IF @suppress_quotename = 0 AND CHARINDEX(N'''', @dbq) > 0
      BEGIN
        WHILE @scan < @pos
        BEGIN
          SET @two = SUBSTRING(@command, @scan, 2);
          SET @one = LEFT(@two, 1);
          IF @inside = N''
          BEGIN
            IF @one IN (N'''', N'"') SET @inside = @one;
            ELSE IF @one = N'[' SET @inside = N']';
            ELSE IF @two = N'--' SELECT @inside = N'--', @scan += 1;
            ELSE IF @two = N'/*' SELECT @inside = N'*/', @depth = 1, @scan += 1;
          END
          ELSE IF @inside = N'--'
          BEGIN
            IF @one IN (NCHAR(10), NCHAR(13)) SET @inside = N'';
          END
          ELSE IF @inside = N'*/'
          BEGIN
            IF @two = N'/*' SELECT @depth += 1, @scan += 1; /* T-SQL block comments nest */
            ELSE IF @two = N'*/' SELECT @depth -= 1, @scan += 1;
            IF @depth = 0 SET @inside = N'';
          END
          ELSE IF @one = @inside
          BEGIN
            IF @two = N']]' SET @scan += 1; ELSE SET @inside = N'';
          END;
          SET @scan += 1;
        END;
      END;
      SET @cmd += REPLACE(SUBSTRING(@command, @start, @pos - @start), @replace_character, @literal)
        + CASE WHEN @inside = N'''' THEN REPLACE(@dbq, N'''', N'''''') ELSE @dbq END;
      SET @start = @pos + 3;
      SET @pos = CHARINDEX(@bracketed, @command, @start);
    END
    SET @cmd += REPLACE(SUBSTRING(@command, @start, 2147483647), @replace_character, @literal);

    BEGIN TRY
      IF @print_dbname = 1
      BEGIN
        PRINT N'/* ' + @thisdb + N' */';
      END

      IF @select_dbname = 1
      BEGIN
        SELECT [ineachdb current database] = @thisdb;
      END

      IF 1 IN (@print_command, @print_command_only)
      BEGIN
        PRINT N'/* For ' + @thisdb + N': */' + @cr;
        /* PRINT truncates at 4,000 characters, so print in chunks, breaking at a line feed or else a space. */
        DECLARE @printpos int = 1, @printlen int, @eol int, @wrapped bit = 0, @chunk nvarchar(4000);
        WHILE @printpos <= DATALENGTH(@cmd) / 2
        BEGIN
          /* A binary collation keeps positions in the same units as DATALENGTH, even in _SC collation databases. */
          SET @chunk = SUBSTRING(@cmd COLLATE Latin1_General_BIN2, @printpos, 4000);
          SELECT @printlen = 4000, @eol = 0; /* @eol = length of a line break just past the chunk, which PRINT stands in for */
          IF DATALENGTH(@cmd) / 2 - @printpos >= 4000
          BEGIN
            IF SUBSTRING(@chunk COLLATE Latin1_General_BIN2, 4000, 1) <> NCHAR(10)
              SET @eol = CASE WHEN SUBSTRING(@cmd COLLATE Latin1_General_BIN2, @printpos + 4000, 1) = NCHAR(10) THEN 1
                              WHEN SUBSTRING(@cmd COLLATE Latin1_General_BIN2, @printpos + 4000, 2) = NCHAR(13) + NCHAR(10) THEN 2
                              ELSE 0 END;
            IF @eol = 0
            BEGIN
              IF CHARINDEX(NCHAR(10), @chunk COLLATE Latin1_General_BIN2) = 0 SET @wrapped = 1;
              SET @printlen = COALESCE(4001 - NULLIF(CHARINDEX(NCHAR(10), REVERSE(@chunk COLLATE Latin1_General_BIN2)), 0),
                                       4001 - NULLIF(CHARINDEX(N' ', REVERSE(@chunk COLLATE Latin1_General_BIN2)), 0), 4000);
              /* Don't cut a surrogate pair (an emoji, for example) in half. */
              IF @printlen = 4000 AND UNICODE(SUBSTRING(@chunk COLLATE Latin1_General_BIN2, 4000, 1)) BETWEEN 55296 AND 56319
                SET @printlen = 3999;
            END;
          END;
          SET @chunk = LEFT(@chunk COLLATE Latin1_General_BIN2, @printlen);
          SET @printpos += @printlen + @eol;
          /* PRINT adds its own line break, so drop the one at the end of the chunk: LF, CRLF, or the CR before a consumed LF. */
          IF SUBSTRING(@chunk COLLATE Latin1_General_BIN2, DATALENGTH(@chunk) / 2, 1) = NCHAR(10)
          BEGIN
            SET @chunk = LEFT(@chunk COLLATE Latin1_General_BIN2, DATALENGTH(@chunk) / 2 - 1);
            SET @eol = 1;
          END;
          IF @eol = 1 AND SUBSTRING(@chunk COLLATE Latin1_General_BIN2, DATALENGTH(@chunk) / 2, 1) = NCHAR(13)
            SET @chunk = LEFT(@chunk COLLATE Latin1_General_BIN2, DATALENGTH(@chunk) / 2 - 1);
          PRINT @chunk;
        END;
        IF @wrapped = 1
          PRINT N'/* WARNING: the command above has a line over 4,000 characters, which PRINT had to split. Rejoin it before running it: a split inside a comment, string, or name changes what it does. */';
        PRINT @cr;
      END

      IF COALESCE(@print_command_only,0) = 0
      BEGIN
        IF @IsAzureSqlDb = 1
        BEGIN
          /* Azure SQL DB: no 3-part names allowed; just run in current DB. */
          EXEC sys.sp_executesql @cmd;
        END
        ELSE
        BEGIN
          SET @exec = @dbq + @sx;
          EXEC @exec @cmd;
        END
      END
    END TRY

    BEGIN CATCH
      SET @msg2 = ERROR_MESSAGE();
      RAISERROR(@msg1, 1, 0, @db, @msg2);
    END CATCH

    FETCH NEXT FROM dbs INTO @db, @dbq;
  END

  CLOSE dbs; 
  DEALLOCATE dbs;
END
GO
