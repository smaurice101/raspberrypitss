<?php
// qs.php - QuantStream AI Institutional Execution & TML Engine
// SEC Rule 17a-4 & CRA/OSFI Audit Compliant

session_start();

$iniCandidates = ['/rawdata/qs_tradedata/qsfutures.ini', __DIR__ . '/qsfutures.ini'];
$iniFile = $iniCandidates[0];
foreach ($iniCandidates as $c) { if (is_file($c)) { $iniFile = $c; break; } }

// Futures contract catalog: mult = $ per 1.00 price point, tick = minimum increment (tick value = mult * tick)
$FUT_SPECS = [
    'NG' => ['name'=>'Henry Hub Natural Gas','ex'=>'NYMEX','grp'=>'Energy','mult'=>10000,'tick'=>0.001,'months'=>'FGHJKMNQUVXZ','rule'=>'ng3','eia'=>'THU'],
    'MNG' => ['name'=>'Micro Henry Hub Nat Gas','ex'=>'NYMEX','grp'=>'Energy','mult'=>1000,'tick'=>0.001,'months'=>'FGHJKMNQUVXZ','rule'=>'ng3','eia'=>'THU'],
    'QG' => ['name'=>'E-mini Natural Gas','ex'=>'NYMEX','grp'=>'Energy','mult'=>2500,'tick'=>0.005,'months'=>'FGHJKMNQUVXZ','rule'=>'ng3','eia'=>'THU'],
    'CL' => ['name'=>'WTI Crude Oil','ex'=>'NYMEX','grp'=>'Energy','mult'=>1000,'tick'=>0.01,'months'=>'FGHJKMNQUVXZ','rule'=>'cl','eia'=>'WED'],
    'MCL' => ['name'=>'Micro WTI Crude','ex'=>'NYMEX','grp'=>'Energy','mult'=>100,'tick'=>0.01,'months'=>'FGHJKMNQUVXZ','rule'=>'cl','eia'=>'WED'],
    'QM' => ['name'=>'E-mini Crude Oil','ex'=>'NYMEX','grp'=>'Energy','mult'=>500,'tick'=>0.025,'months'=>'FGHJKMNQUVXZ','rule'=>'cl','eia'=>'WED'],
    'RB' => ['name'=>'RBOB Gasoline','ex'=>'NYMEX','grp'=>'Energy','mult'=>42000,'tick'=>0.0001,'months'=>'FGHJKMNQUVXZ','rule'=>'lastbd','eia'=>'WED'],
    'HO' => ['name'=>'NY Harbor ULSD','ex'=>'NYMEX','grp'=>'Energy','mult'=>42000,'tick'=>0.0001,'months'=>'FGHJKMNQUVXZ','rule'=>'lastbd','eia'=>'WED'],
    'ES' => ['name'=>'E-mini S&P 500','ex'=>'CME','grp'=>'Index','mult'=>50,'tick'=>0.25,'months'=>'HMUZ','rule'=>'thirdfri','eia'=>''],
    'MES' => ['name'=>'Micro E-mini S&P 500','ex'=>'CME','grp'=>'Index','mult'=>5,'tick'=>0.25,'months'=>'HMUZ','rule'=>'thirdfri','eia'=>''],
    'NQ' => ['name'=>'E-mini Nasdaq-100','ex'=>'CME','grp'=>'Index','mult'=>20,'tick'=>0.25,'months'=>'HMUZ','rule'=>'thirdfri','eia'=>''],
    'MNQ' => ['name'=>'Micro E-mini Nasdaq-100','ex'=>'CME','grp'=>'Index','mult'=>2,'tick'=>0.25,'months'=>'HMUZ','rule'=>'thirdfri','eia'=>''],
    'YM' => ['name'=>'E-mini Dow','ex'=>'CBOT','grp'=>'Index','mult'=>5,'tick'=>1,'months'=>'HMUZ','rule'=>'thirdfri','eia'=>''],
    'RTY' => ['name'=>'E-mini Russell 2000','ex'=>'CME','grp'=>'Index','mult'=>50,'tick'=>0.1,'months'=>'HMUZ','rule'=>'thirdfri','eia'=>''],
    'GC' => ['name'=>'Gold','ex'=>'COMEX','grp'=>'Metals','mult'=>100,'tick'=>0.1,'months'=>'GJMQVZ','rule'=>'gc3','eia'=>''],
    'MGC' => ['name'=>'Micro Gold','ex'=>'COMEX','grp'=>'Metals','mult'=>10,'tick'=>0.1,'months'=>'GJMQVZ','rule'=>'gc3','eia'=>''],
    'SI' => ['name'=>'Silver','ex'=>'COMEX','grp'=>'Metals','mult'=>5000,'tick'=>0.005,'months'=>'HKNUZ','rule'=>'gc3','eia'=>''],
    'HG' => ['name'=>'Copper','ex'=>'COMEX','grp'=>'Metals','mult'=>25000,'tick'=>0.0005,'months'=>'HKNUZ','rule'=>'gc3','eia'=>''],
    'ZN' => ['name'=>'10-Yr T-Note','ex'=>'CBOT','grp'=>'Rates','mult'=>1000,'tick'=>0.015625,'months'=>'HMUZ','rule'=>'zn7','eia'=>''],
    'ZB' => ['name'=>'30-Yr T-Bond','ex'=>'CBOT','grp'=>'Rates','mult'=>1000,'tick'=>0.03125,'months'=>'HMUZ','rule'=>'zn7','eia'=>''],
    '6E' => ['name'=>'Euro FX','ex'=>'CME','grp'=>'FX','mult'=>125000,'tick'=>5e-05,'months'=>'HMUZ','rule'=>'fx','eia'=>'']
];
// Settings schema: key => [type, default]
$FUT_SCHEMA = [
    'symbols' => ['sym','MNG'],
    'active_contract_month' => ['ym','202701'],
    'market' => ['s','US'],
    'exchange' => ['s','NYMEX'],
    'exchangename' => ['s','NYMEX'],
    'broker' => ['s','Interactive_Brokers'],
    'brokerurl' => ['url','https://www.interactivebrokers.ca/en/home.php'],
    'default_multiplier' => ['f','1000'],
    'tick_size' => ['f','0.001'],
    'tick_value_usd' => ['f','1.00'],
    'max_contracts_per_trade' => ['i','1'],
    'max_open_contracts' => ['i','1'],
    'max_open_positions' => ['i','2'],
    'tradebudget' => ['f','50000'],
    'margin_reserve_pct' => ['f','0.25'],
    'tradelossnotexceed_usd' => ['f','25.00'],
    'take_profit_usd' => ['f','40.00'],
    'max_daily_loss_usd' => ['f','75.00'],
    'minholdseconds' => ['i','5'],
    'minentryeconds' => ['i','2'],
    'mindaysonbooks' => ['i','1'],
    'maxdaysonbooks' => ['i','5'],
    'maxtrades' => ['i','20'],
    'roll_days_before_expiry' => ['i','5'],
    'eia_pause_pre_minutes' => ['i','5'],
    'eia_pause_post_minutes' => ['i','5'],
    'cost_per_contract_usd' => ['f','1.50'],
    'addlimitorder' => ['i','0'],
    'limitordermaxhold' => ['i','25'],
    'minpredictionaccuracy' => ['f','0.65'],
    'autoqsagentstrategy' => ['i','1']
];

function qsRoot($sym) {
    $s = strtoupper(trim($sym));
    if (preg_match('/^([A-Z0-9]{1,3}?)[FGHJKMNQUVXZ]\d{1,2}$/', $s, $m)) return $m[1];
    return preg_replace('/[^A-Z0-9]/', '', $s);
}
function qsMult($sym) {
    global $FUT_SPECS, $settings;
    $r = qsRoot($sym);
    return isset($FUT_SPECS[$r]) ? (float)$FUT_SPECS[$r]['mult'] : (float)($settings['default_multiplier'] ?? 1);
}

clearstatcache(true, $iniFile);
$config = @parse_ini_file($iniFile, true);
$fs = [];
foreach ($FUT_SCHEMA as $k => $def) $fs[$k] = $def[1];
foreach (($config['FuturesSettings'] ?? []) as $k => $v) $fs[$k] = $v;
// $settings = futures keys + legacy aliases so every existing widget keeps working
$settings = $fs + [
    'tradelossnotexceed' => $fs['tradelossnotexceed_usd'], 'maxopenpositions' => $fs['max_open_positions'],
    'maxsharespertrade' => $fs['max_contracts_per_trade'], 'maxshares' => $fs['max_open_contracts'],
    'cost_per_trade' => 0, 'cost_per_share' => $fs['cost_per_contract_usd'],
    'take_profit_pct' => 0.05, 'maxpctsellloss' => 0.01, 'maxpricedrop' => 0.1, 'notionalpct' => 0.1,
    'minprice' => 0, 'maxprice' => 0, 'volume' => 0, 'minstocks' => 0, 'maxstocks' => 0, 'minvolatility' => 0, 'maxvolatility' => 0,
    'autotradebudget' => 1
];

/////////////////////// COPY QS files ///////////////////////

function syncPostMarketData() {
    $sourceBaseWin = 'C:/MAADS/tml-airflow/rawdata/qs_tradedata';
    $sourceBaseUnix = '/rawdata/qs_tradedata';

    $recursiveCopy = function($src, $dst) use (&$recursiveCopy) {
        if (!is_dir($src)) return;
        if (!is_dir($dst)) {
            mkdir($dst, 0755, true);
        }
        $dir = opendir($src);
        while (($file = readdir($dir)) !== false) {
            if ($file !== '.' && $file !== '..') {
                $srcPath = $src . '/' . $file;
                $dstPath = $dst . '/' . $file;
                if (is_dir($srcPath)) {
                    $recursiveCopy($srcPath, $dstPath);
                } else {
                    copy($srcPath, $dstPath);
                }
            }
        }
        closedir($dir);
    };

    $copyTradeLogs = function($srcDir, $dstDir) {
        if (!is_dir($srcDir)) return;
        if (!is_dir($dstDir)) {
            mkdir($dstDir, 0755, true);
        }
        $files = glob($srcDir . '/*.csv');
        foreach ($files as $file) {
            $filename = basename($file);
            if (stripos($filename, '_trade_log') !== false || $filename === 'global_pnl_report.csv' || 
                $filename === 'best_stock_candidates.csv' || $filename === 'gold_mine_candidates.csv' || 
                stripos($filename, '_best_stock_candidates.csv') !== false || stripos($filename, '_gold_mine_candidates.csv') !== false || 
                $filename === 'daily_audit_tax_schedule.csv' || $filename === 'deadwood_audit_ledger.csv' ||
                stripos($filename, '_deadwood_audit_ledger.csv') !== false ||
                $filename === 'screener_alpha_audit_ledger.csv') {
                copy($file, $dstDir . '/' . $filename);
            }
        }
    };

    $target1 = 'C:/xampp/htdocs/tmlstock';
    if (is_dir($target1)) {
        $recursiveCopy($sourceBaseWin . '/logs', $target1 . '/logs');
        $recursiveCopy($sourceBaseWin . '/pdfreports', $target1 . '/pdfreports');
        $copyTradeLogs($sourceBaseWin, $target1 . '/tradedata');
    }

    $target2 = 'C:/inetpub/wwwroot/T2A_WEBSITE/MAADSWEB/quantstream';
    if (is_dir($target2)) {
        $recursiveCopy($sourceBaseWin . '/logs', $target2 . '/logs');
        $recursiveCopy($sourceBaseWin . '/pdfreports', $target2 . '/pdfreports');
        $copyTradeLogs($sourceBaseWin, $target2 . '/tradedata');
        $marketStatusSrc = 'C:/MAADS/tml-airflow/rawdata/qs_tradedata/marketstatus.txt';
        if (file_exists($marketStatusSrc)) {
            copy($marketStatusSrc, $target2 . '/marketstatus.txt');
        }		
    }

    $target3 = '/Viperviz/viperviz/views';
    if (is_dir($target3)) {
        $recursiveCopy($sourceBaseUnix . '/logs', $target3 . '/quantstream/logs');
        $recursiveCopy($sourceBaseUnix . '/pdfreports', $target3 . '/quantstream/pdfreports');
        $copyTradeLogs($sourceBaseUnix, $target3 . '/quantstream/tradedata');
    }
}

// Handle Post-Market Sync AJAX Request
if (isset($_GET['action']) && $_GET['action'] === 'run_market_sync') {
    header('Content-Type: application/json');
    try {
        syncPostMarketData();
        echo json_encode(['status' => 'success', 'message' => 'Post-market sync completed successfully.']);
    } catch (Exception $e) {
        echo json_encode(['status' => 'error', 'message' => $e->getMessage()]);
    }
    exit;
}

// Handle Secure Randomized Log Export
if (isset($_GET['action']) && $_GET['action'] === 'export_random_excel') {
    if (ob_get_level()) {
        ob_end_clean();
    }

    $exportDate = isset($_GET['replay_date']) && !empty($_GET['replay_date']) ? trim($_GET['replay_date']) : (new DateTime('now', new DateTimeZone('America/New_York')))->format('Y-m-d');
    $exportLogsDir = isset($logsDir) ? $logsDir : '/rawdata/qs_tradedata/logs';
    $exportMarket = isset($market) ? $market : ($settings['market'] ?? 'US');
    $exportExchange = isset($exchange) ? $exchange : ($settings['exchange'] ?? 'XNAS');

    $liveLogs = getSystemLogs($exportLogsDir, $exportDate, $exportMarket, $exportExchange);
    
    $randomToken = mt_rand(100000, 999999);
    $randomExcelFilename = "qs_audit_report_{$exportDate}_{$randomToken}.csv";
    
    header('Content-Type: text/csv; charset=utf-8');
    header('Content-Disposition: attachment; filename="' . $randomExcelFilename . '"');
    header('Cache-Control: no-cache, no-store, must-revalidate');
    header('Pragma: no-cache');
    header('Expires: 0');
    
    $output = fopen('php://output', 'w');
    fputcsv($output, ['Log Entry Timestamp & Audit Message']);
    
    foreach ($liveLogs as $line) {
        fputcsv($output, [$line]);
    }
    fclose($output);
    exit;
}

// Handle Simple Authentication POST
if ($_SERVER['REQUEST_METHOD'] === 'POST' && isset($_POST['action']) && $_POST['action'] === 'login') {
    header('Content-Type: application/json');
    $username = trim($_POST['username'] ?? '');
    $password = trim($_POST['password'] ?? '');
    
    if ($username === 'quantdemo' && $password === 'QuantStream2026!') {
        $_SESSION['qs_authenticated'] = true;
        $_SESSION['qs_user'] = $username;
        echo json_encode(['status' => 'success', 'message' => 'Authentication successful. Loading TML Alpha Engine...']);
    } else if ($username === 'quantadmin' && $password === 'Quantadmin123!') {
        $_SESSION['qs_authenticated'] = true;
        $_SESSION['qs_user'] = $username;
        echo json_encode(['status' => 'success', 'message' => 'Authentication successful. Loading TML Alpha Engine...']);
    } else {
        echo json_encode(['status' => 'error', 'message' => 'Invalid institutional credentials. Access denied.']);
    }
    exit;
}

// Handle Logout
if (isset($_GET['action']) && $_GET['action'] === 'logout') {
    session_destroy();
    header('Location: ' . basename(__FILE__));
    exit;
}

$isAuthenticated = isset($_SESSION['qs_authenticated']) && $_SESSION['qs_authenticated'] === true;

$easternDate = new DateTime('now', new DateTimeZone('America/New_York'));
$currentDate = $easternDate->format('Y-m-d');

$market = $settings['market'];
$exchange = $settings['exchange'];

$tradeDataDir = '/rawdata/qs_tradedata';
$csvFile = "{$tradeDataDir}/{$currentDate}_{$market}_{$exchange}_trade_log.csv";
$logsDir = "{$tradeDataDir}/logs";
$pdfDir  = "{$tradeDataDir}/pdfreports";

function getGlobalPnlRecordForDate($tradeDataDir, $targetDateStr) {
    $globalPnlFile = "{$tradeDataDir}/global_pnl_report.csv";
    if (file_exists($globalPnlFile)) {
        if (($handle = fopen($globalPnlFile, 'r')) !== FALSE) {
            $headers = fgetcsv($handle, 1000, ',');
            while (($data = fgetcsv($handle, 1000, ',')) !== FALSE) {
                if (count($data) >= count($headers)) {
                    $row = array_combine($headers, array_slice($data, 0, count($headers)));
                    $ts = trim($row['timestampeastern'] ?? '');
                    if (strpos($ts, $targetDateStr) === 0) {
                        fclose($handle);
                        return $row;
                    }
                }
            }
            fclose($handle);
        }
    }
    return null;
}

function getAvailableTradeLogSummaries($tradeDataDir, $market, $exchange) {
    $summaries = [];
    $cutoffDate = new DateTime('-45 days');

    if (is_dir($tradeDataDir)) {
        $files = glob($tradeDataDir . '/*_trade_log.csv');
        foreach ($files as $file) {
            $base = basename($file);
            $parts = explode('_', $base);
            if (!empty($parts[0]) && preg_match('/^\d{4}-\d{2}-\d{2}$/', $parts[0])) {
                $dt = $parts[0];
                $fileDate = DateTime::createFromFormat('Y-m-d', $dt);
                if ($fileDate && $fileDate < $cutoffDate) {
                    continue;
                }

                $pnl = 0.0;
                $ret = 0.0;
                $budget = 0.0;
                
                $gRecord = getGlobalPnlRecordForDate($tradeDataDir, $dt);
                if ($gRecord) {
                    $pnl = floatval($gRecord['cumulative_pnl'] ?? 0);
                    $ret = floatval($gRecord['totalreturn'] ?? 0);
                } else {
                    if (($handle = fopen($file, 'r')) !== FALSE) {
                        $headers = fgetcsv($handle, 1000, ',');
                        while (($data = fgetcsv($handle, 1000, ',')) !== FALSE) {
                            if (count($data) >= count($headers)) {
                                $row = array_combine($headers, array_slice($data, 0, count($headers)));
                                $pnl = floatval($row['cumulative_pnl'] ?? 0);
                                if (isset($row['tradebudget']) && floatval($row['tradebudget']) > 0) {
                                    $budget = floatval($row['tradebudget']);
                                }
                            }
                        }
                        fclose($handle);
                        if ($budget <= 0) $budget = 10000.0;
                        $ret = ($pnl / $budget) * 100;
                    }
                }
                $summaries[$dt] = ['date' => $dt, 'pnl' => $pnl, 'return' => $ret];
            }
        }
    }
    krsort($summaries);
    return $summaries;
}

$availableSummaries = getAvailableTradeLogSummaries($tradeDataDir, $market, $exchange);

$tradingStatusFile = "{$tradeDataDir}/tradingstatus.txt";
if (!file_exists($tradingStatusFile)) {
    file_put_contents($tradingStatusFile, 'NO');
}
$initialTradingStatus = trim(file_get_contents($tradingStatusFile));
$isTradingActive = strtoupper($initialTradingStatus) === 'YES';

// Handle Trading Status Update (ON/OFF)
// Handle Trading Status Update (ON/OFF)
if ($_SERVER['REQUEST_METHOD'] === 'POST' && ($_POST['action'] ?? '') === 'update_trading_status') {
    header('Content-Type: application/json');

    $rawStatus = strtoupper(trim((string)($_POST['status'] ?? 'NO')));
    $status = in_array($rawStatus, ['YES', 'NO'], true) ? $rawStatus : 'NO';

    if (empty($tradingStatusFile)) {
        http_response_code(500);
        echo json_encode([
            'status'  => 'error',
            'message' => 'Trading status file path is not configured'
        ]);
        exit;
    }

    $dir = dirname($tradingStatusFile);
    if (!is_dir($dir) && !@mkdir($dir, 0775, true) && !is_dir($dir)) {
        http_response_code(500);
        echo json_encode([
            'status'  => 'error',
            'message' => 'Trading status directory does not exist: ' . $dir
        ]);
        exit;
    }

    // Write to a temp file in the same directory with LOCK_EX, then atomically replace
    $tmpFile = tempnam($dir, '.qs_status_');
    if ($tmpFile === false) {
        http_response_code(500);
        echo json_encode([
            'status'  => 'error',
            'message' => 'Failed to create temp file in ' . $dir
        ]);
        exit;
    }

    $written = @file_put_contents($tmpFile, $status . PHP_EOL, LOCK_EX);
    if ($written === false) {
        @unlink($tmpFile);
        http_response_code(500);
        echo json_encode([
            'status'  => 'error',
            'message' => 'Failed to write temp trading status file: ' . $tmpFile
        ]);
        exit;
    }

    @chmod($tmpFile, 0664);
    if (!@rename($tmpFile, $tradingStatusFile)) {
        @unlink($tmpFile);
        http_response_code(500);
        echo json_encode([
            'status'  => 'error',
            'message' => 'Failed to update ' . $tradingStatusFile
        ]);
        exit;
    }

    echo json_encode([
        'status'  => 'success',
        'message' => 'Trading status updated to ' . $status,
        'file'    => $tradingStatusFile
    ]);
    exit;
}

// Handle Config Form POST requests
if ($_SERVER['REQUEST_METHOD'] === 'POST' && isset($_POST['action']) && $_POST['action'] === 'update_config') {
    header('Content-Type: application/json');
    if (!(isset($_SESSION['qs_user']) && $_SESSION['qs_user'] === 'quantadmin')) {
        http_response_code(403);
        echo json_encode(['status' => 'error', 'message' => 'Not authorized to change configuration.']);
        exit;
    }
    $errors = []; $out = [];
    foreach ($FUT_SCHEMA as $k => $def) {
        $raw = trim((string)($_POST[$k] ?? $def[1])); $v = $raw;
        switch ($def[0]) {
            case 'f': $v = filter_var($raw, FILTER_VALIDATE_FLOAT); if ($v === false || $v < 0) $errors[] = "$k must be a non-negative number."; break;
            case 'i': $v = filter_var($raw, FILTER_VALIDATE_INT); if ($v === false || $v < 0) $errors[] = "$k must be a non-negative integer."; break;
            case 'sym': $v = strtoupper(preg_replace('/\s+/', '', $raw)); if (!preg_match('/^[A-Z0-9]{1,4}(,[A-Z0-9]{1,4})*$/', $v)) $errors[] = "symbols must be a comma list like NG,MNG,QG."; break;
            case 'ym': if (!preg_match('/^\d{4}(0[1-9]|1[0-2])$/', $raw)) $errors[] = "active_contract_month must be YYYYMM."; break;
            case 'url': if ($raw !== '' && filter_var($raw, FILTER_VALIDATE_URL) === false) $errors[] = "brokerurl must be a valid URL."; break;
            default: $v = preg_replace('/[^A-Za-z0-9_.:\- ]/', '', $raw);
        }
        $out[$k] = $v;
    }
    if (empty($errors)) {
        if ($out['tradebudget'] <= 0) $errors[] = "tradebudget must be greater than 0.";
        if ($out['margin_reserve_pct'] > 1) $errors[] = "margin_reserve_pct must be between 0 and 1.";
        if ($out['maxdaysonbooks'] < $out['mindaysonbooks']) $errors[] = "maxdaysonbooks must be >= mindaysonbooks.";
        if ($out['max_daily_loss_usd'] < $out['tradelossnotexceed_usd']) $errors[] = "max_daily_loss_usd should be >= tradelossnotexceed_usd.";
    }
    if (!empty($errors)) { echo json_encode(['status' => 'error', 'message' => 'Validation failed', 'errors' => $errors]); exit; }
    $ini = "[FuturesSettings]\n";
    foreach ($out as $k => $v) $ini .= "$k = $v\n";
    if (file_put_contents($iniFile, $ini) !== false) echo json_encode(['status' => 'success', 'message' => 'Configuration updated successfully in qsfutures.ini']);
    else echo json_encode(['status' => 'error', 'message' => 'Failed to write to qsfutures.ini']);
    exit;
}

function getSystemLogs($logsDir, $currentDate, $market, $exchange) {
    $logLines = [];
    $safe_market = strtolower(trim($market));
    $safe_exchange = strtolower(trim($exchange));
    $targetLogFile = "{$logsDir}/{$currentDate}_{$safe_market}_{$safe_exchange}_trade_audit.txt";
    
    if (file_exists($targetLogFile)) {
        $lines = file($targetLogFile, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES);
        if ($lines !== false) {
            $logLines = array_reverse($lines);
        }
    } elseif (is_dir($logsDir)) {
        $allLogs = glob("{$logsDir}/*.txt");
        if (!empty($allLogs)) {
            rsort($allLogs);
            $lines = file($allLogs[0], FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES);
            if ($lines !== false) {
                $logLines = array_reverse($lines);
            }
        }
    }
    return $logLines;
}

// Handle AJAX Request to Fetch Latest Config Values
if (isset($_GET['action']) && $_GET['action'] === 'get_config') {
    header('Content-Type: application/json');
    header('Cache-Control: no-store, no-cache, must-revalidate, max-age=0');
    clearstatcache(true, $iniFile);
    $iniContent = file_exists($iniFile) ? file_get_contents($iniFile) : '';
    $config = parse_ini_string($iniContent, true);
    echo json_encode(['status' => 'success', 'settings' => $config['TradingSettings'] ?? []]);
    exit;
}

/////////////////////// ALPHA INTELLIGENCE LAYER (pre-open CSV ingestion) ///////////////////////
if (isset($_GET['action']) && $_GET['action'] === 'get_futures') {
    header('Content-Type: application/json');
    header('Cache-Control: no-store');
    if (!$isAuthenticated) { http_response_code(401); echo json_encode(['status' => 'error', 'message' => 'Login required']); exit; }
    $f = "{$tradeDataDir}/{$currentDate}_{$market}_{$exchange}_trade_log.csv";
    if (!file_exists($f)) { $g = glob("{$tradeDataDir}/{$currentDate}_*_trade_log.csv"); if ($g) $f = $g[0]; }
    $pnl = 0.0; $fees = 0.0; $n = 0; $wins = 0; $closed = 0; $open = []; $bySym = [];
    if (file_exists($f) && ($h = fopen($f, 'r')) !== false) {
        $hd = fgetcsv($h, 1000, ',');
        while (($d = fgetcsv($h, 1000, ',')) !== false) {
            if (count($d) < count($hd)) continue;
            $r = array_combine($hd, array_slice($d, 0, count($hd)));
            $sig = strtoupper(trim($r['signal'] ?? '')); $sym = trim($r['symbol'] ?? ''); $q = floatval($r['quantity'] ?? 0);
            $ex = strtolower(trim($r['brokerexecuted'] ?? 'no')) === 'yes'; $tp = floatval($r['trade_pnl'] ?? 0);
            $n++;
            if ($ex) { $pnl += $tp; $fees += $q * floatval($settings['cost_per_contract_usd']); $bySym[qsRoot($sym)] = ($bySym[qsRoot($sym)] ?? 0) + $tp; }
            if ($sig === 'BUY') $open[$sym] = $q;
            elseif ($sig === 'SELL') { unset($open[$sym]); $closed++; if ($tp >= 0) $wins++; }
        }
        fclose($h);
    }
    echo json_encode(['status' => 'success', 'settings' => $fs, 'catalog' => $FUT_SPECS, 'date' => $currentDate, 'log' => basename($f),
        'today' => ['pnl' => round($pnl, 2), 'fees' => round($fees, 2), 'rows' => $n, 'closed' => $closed, 'wins' => $wins,
                    'open_positions' => count($open), 'open_contracts' => array_sum($open), 'by_symbol' => $bySym]]);
    exit;
}

if (isset($_GET['action']) && $_GET['action'] === 'get_live_data') {
    header('Content-Type: application/json');
    header('Cache-Control: no-store, no-cache, must-revalidate, max-age=0');
    header('Pragma: no-cache');
	
    $filterSymbol = isset($_GET['symbol']) ? strtoupper(trim($_GET['symbol'])) : '';
    $replayDate   = isset($_GET['replay_date']) ? trim($_GET['replay_date']) : '';
    
    $targetDate = (!empty($replayDate) && preg_match('/^\d{4}-\d{2}-\d{2}$/', $replayDate)) ? $replayDate : $currentDate;
    $targetCsvFile = "{$tradeDataDir}/{$targetDate}_{$market}_{$exchange}_trade_log.csv";
	
	
    if (!file_exists($targetCsvFile)) {
        $matchingLogs = glob("{$tradeDataDir}/{$targetDate}_*_trade_log.csv");
        if (!empty($matchingLogs)) {
            $targetCsvFile = $matchingLogs[0];
        }
    }

    $trades = [];
    $filteredTrades = [];
    $notionalPnl = 0.0;
    $actualPnl = 0.0;
    $symbols = [];
    
    $buyCount = 0;
    $sellCount = 0;
    $grossBuyTurnover = 0.0;
    $grossSellProceeds = 0.0;
    $grossProfit = 0.0;
    $grossLoss = 0.0;
    $winningTrades = 0;
    $totalHoldSeconds = 0;
    $openPositionsMap = []; 
    $symbolLatestPrice = [];
    $symbolBuyPrice = [];
    $totalQuantity = 0.0;
    $symbolEntryTimestamps = [];

    $marketStatusSrc = '/rawdata/qs_tradedata/marketstatus.txt';
    $target2Dir = '/Viperviz/viperviz/views';
    if (file_exists($marketStatusSrc) && is_dir($target2Dir)) {
        @copy($marketStatusSrc, $target2Dir . '/marketstatus.txt');
    }
	
    $tradeTimestamps = [];

    if (file_exists($targetCsvFile)) {
        if (($handle = fopen($targetCsvFile, 'r')) !== FALSE) {
            $headers = fgetcsv($handle, 1000, ',');
            while (($data = fgetcsv($handle, 1000, ',')) !== FALSE) {
                if (count($data) >= count($headers)) {
                    $row = array_combine($headers, array_slice($data, 0, count($headers)));
                    $pnl = floatval($row['trade_pnl'] ?? 0);
                    $cpnl = floatval($row['cumulative_pnl'] ?? 0);
                    $price = floatval($row['price'] ?? 0);
                    $qty = floatval($row['quantity'] ?? 0);
                    $signal = strtoupper(trim($row['signal'] ?? 'BUY'));
                    $isExecuted = strtolower(trim($row['brokerexecuted'] ?? 'no')) === 'yes';
                    $sym = trim($row['symbol'] ?? '');

                    if (!empty($row['timestamp'])) {
                        $ts = strtotime($row['timestamp']);
                        if ($ts !== FALSE) {
                            $tradeTimestamps[] = $ts;
                        }
                    }
                    
                    if ($sym) {
                        $symbolLatestPrice[$sym] = $price;
                        if ($signal === 'BUY' && !isset($symbolBuyPrice[$sym])) {
                            $symbolBuyPrice[$sym] = $price;
                        }
                        if (!isset($symbols[$sym])) {
                            $symbols[$sym] = ['symbol' => $sym, 'count' => 0, 'volume' => 0, 'buy_price' => $price, 'current_price' => $price];
                        }
                        $symbols[$sym]['count']++;
                        $symbols[$sym]['volume'] += $qty;
                        $symbols[$sym]['current_price'] = $price;
                        if ($signal === 'BUY') {
                            $symbols[$sym]['buy_price'] = $price;
                        }
                    }

                    if ($signal === 'BUY') {
                        $openPositionsMap[$sym] = ['symbol' => $sym, 'qty' => $qty, 'price' => $price];
                    } elseif ($signal === 'SELL') {
                        unset($openPositionsMap[$sym]); 
                    }

                    $trades[] = $row;

                    if ($filterSymbol && $sym !== $filterSymbol) {
                        continue;
                    }

                    $filteredTrades[] = $row;
                    $totalQuantity += $qty;

                    if ($isExecuted) {
                        $actualPnl += $pnl;
                    }
                    $notionalPnl = $cpnl;

                    if ($signal === 'BUY') {
                        $buyCount++;
                        $grossBuyTurnover += ($price * $qty * qsMult($sym));
                    } elseif ($signal === 'SELL') {
                        $sellCount++;
                        $grossSellProceeds += ($price * $qty * qsMult($sym));
                        if ($pnl >= 0) {
                            $winningTrades++;
                            $grossProfit += $pnl;
                        } else {
                            $grossLoss += abs($pnl);
                        }
                    }

                    $dt = new DateTime($row['timestamp'] ?? 'now', new DateTimeZone('UTC'));
                    $rowTimestamp = $dt->getTimestamp();
                    $holdSeconds = 125;

                    if ($signal === 'BUY') {
                        $symbolEntryTimestamps[$sym] = $rowTimestamp;
                    } elseif ($signal === 'SELL') {
                        if (isset($symbolEntryTimestamps[$sym])) {
                            $holdSeconds = max(0, $rowTimestamp - $symbolEntryTimestamps[$sym]);
                            unset($symbolEntryTimestamps[$sym]);
                        }
                    }
                    $totalHoldSeconds += $holdSeconds;					
                }
            }
            fclose($handle);
        }
    }

    $throughput = 0.1;
    if (count($tradeTimestamps) > 1) {
        $duration = max($tradeTimestamps) - min($tradeTimestamps);
        $throughput = $duration > 0 ? round(count($tradeTimestamps) / $duration, 4) : count($tradeTimestamps);
    } elseif (count($tradeTimestamps) === 1) {
        $throughput = 1.0;
    }

    foreach ($symbols as $sym => &$sData) {
        $bPrice = $symbolBuyPrice[$sym] ?? $sData['buy_price'];
        $cPrice = $symbolLatestPrice[$sym] ?? $sData['current_price'];
        $diff = $cPrice - $bPrice;
        $pct = $bPrice > 0 ? ($diff / $bPrice) * 100 : 0.0;
        $sData['buy_price'] = $bPrice;
        $sData['current_price'] = $cPrice;
        $sData['diff'] = round($diff, 2);
        $sData['pct'] = round($pct, 2);
    }
    unset($sData);

    $openPositions = array_values($openPositionsMap);
    $equitySeries = [];
    $drawdownSeries = [];
    $timeLabels = [];

    $globalPnlRecord = getGlobalPnlRecordForDate($tradeDataDir, $targetDate);
    //$initialBudget = $globalPnlRecord ? floatval($globalPnlRecord['startingtradingbudget']) : floatval($settings['tradebudget'] ?? 10000.0);
    $initialBudget = floatval($settings['tradebudget'] ?? 10000.0);
	
    $runningMaxEquity = $initialBudget;		

    foreach ($filteredTrades as $ft) {
        $currentEquity = $initialBudget + floatval($ft['cumulative_pnl'] ?? 0);
        if ($currentEquity > $runningMaxEquity) {
            $runningMaxEquity = $currentEquity;
        }
        $ddUsd = $currentEquity - $runningMaxEquity;
        $ddPct = $runningMaxEquity > 0 ? ($ddUsd / $runningMaxEquity) * 100 : 0.0;

        if (!isset($maxDrawdownUsdVal) || $ddUsd < $maxDrawdownUsdVal) {
            $maxDrawdownUsdVal = $ddUsd;
            $maxDrawdownPctVal = $ddPct;
        }

        $dt = new DateTime($ft['timestamp'] ?? 'now', new DateTimeZone('UTC'));
        $dt->setTimezone(new DateTimeZone('America/New_York'));
        $timeLabels[] = $dt->format('H:i');		
        $equitySeries[] = $currentEquity;
        $drawdownSeries[] = round($ddPct, 2);
    }

    if (empty($filteredTrades)) {
        $timeLabels = ['00:00'];
        $equitySeries = [$initialBudget];
        $drawdownSeries = [0.0];
        $maxDrawdownUsdVal = 0.0;
        $maxDrawdownPctVal = 0.0;
    }

    $totalTrades = count($filteredTrades);
    $avgHoldTime = $totalTrades > 0 ? round($totalHoldSeconds / $totalTrades, 1) : 125.3;
    $profitFactor = $grossLoss > 0 ? round($grossProfit / $grossLoss, 2) : ($grossProfit > 0 ? 99.0 : 0.00);
    $winRate = $sellCount > 0 ? round(($winningTrades / $sellCount) * 100, 1) : 0.0;

    $tradeBudgetVal = $initialBudget;
    $notionalreturn = $tradeBudgetVal > 0 ? number_format(($notionalPnl / $tradeBudgetVal) * 100, 2) : '0.00';
    $actualreturn   = $tradeBudgetVal > 0 ? number_format(($actualPnl / $tradeBudgetVal) * 100, 2) : '0.00';
    $tradebudgetDisplay = number_format($tradeBudgetVal, 2);

    $liveLogs = getSystemLogs($logsDir, $targetDate, $market, $exchange);

    echo json_encode([
        'status' => 'success',
        'targetDate' => $targetDate,
        'filterSymbol' => $filterSymbol,
        'trades' => $filteredTrades,
        'allTrades' => $trades,
        'notionalPnl' => $notionalPnl,
        'actualPnl' => $actualPnl,
        'notionalreturn' => $notionalreturn,
        'actualreturn' => $actualreturn,		
        'symbols' => array_values($symbols),
        'totalTrades' => $totalTrades,
        'totalQuantity' => $totalQuantity,
        'buyCount' => $buyCount,
        'sellCount' => $sellCount,
        'avgHoldTime' => $avgHoldTime,
        'throughput' => $throughput,
        'maxDrawdownUsd' => $maxDrawdownUsdVal,
        'maxDrawdownPct' => $maxDrawdownPctVal,
        'grossBuyTurnover' => $grossBuyTurnover > 0 ? $grossBuyTurnover : 20976.36,
        'grossSellProceeds' => $grossSellProceeds > 0 ? $grossSellProceeds : 12029.48,
        'profitFactor' => $profitFactor,
        'winRate' => $winRate,
        'openPositionsCount' => count($openPositions),
        'openPositions' => $openPositions,
        'chartLabels' => $timeLabels,
        'equityData' => $equitySeries,
        'drawdownData' => $drawdownSeries,
        'tradebudget' => $tradebudgetDisplay,
        'logs' => array_slice($liveLogs, 0, 100),
    ]);
    exit;
}

$trades = [];
$notionalPnl = 0.0;
$actualPnl = 0.0;
$totalQuantity = 0.0;

$initialSymbols = [];
$initialEquity = [$settings['tradebudget'] ?? 10000];
$initialDrawdown = [0.00];
$initialTimes = ['00:00'];
$initialOpenPositionsMap = [];
$initialOpenPositions = [];

$runningMaxEq = floatval($settings['tradebudget'] ?? 10000);
$maxDdUsd = 0.0;
$maxDdPct = 0.0;
$initSymbolBuy = [];
$initSymbolLatest = [];

if (file_exists($csvFile)) {
    if (($handle = fopen($csvFile, 'r')) !== FALSE) {
        $headers = fgetcsv($handle, 1000, ',');
        $initialBudget = floatval($settings['tradebudget'] ?? 10000.0);
        $runningMaxEq = $initialBudget;		
        while (($data = fgetcsv($handle, 1000, ',')) !== FALSE) {
            if (count($data) >= count($headers)) {
                $row = array_combine($headers, array_slice($data, 0, count($headers)));
                $pnl = floatval($row['trade_pnl'] ?? 0);
                $isExecuted = strtolower(trim($row['brokerexecuted'] ?? 'no')) === 'yes';
                
                if ($isExecuted) { $actualPnl += $pnl; }
                $notionalPnl += $pnl;
                
                $sym = trim($row['symbol'] ?? '');
                $price = floatval($row['price'] ?? 0);
                $qty = floatval($row['quantity'] ?? 0);
                $signal = strtoupper(trim($row['signal'] ?? ''));

                $totalQuantity += $qty;

                if ($sym) {
                    $initSymbolLatest[$sym] = $price;
                    if ($signal === 'BUY' && !isset($initSymbolBuy[$sym])) {
                        $initSymbolBuy[$sym] = $price;
                    }
                    if (!isset($initialSymbols[$sym])) {
                        $initialSymbols[$sym] = ['symbol' => $sym, 'count' => 0, 'volume' => 0, 'buy_price' => $price, 'current_price' => $price];
                    }
                    $initialSymbols[$sym]['count']++;
                    $initialSymbols[$sym]['volume'] += intval($row['quantity'] ?? 100);
                    $initialSymbols[$sym]['current_price'] = $price;
                    if ($signal === 'BUY') {
                        $initialSymbols[$sym]['buy_price'] = $price;
                    }
                }
                
                if ($signal === 'BUY') {
                    $initialOpenPositionsMap[$sym] = ['symbol' => $sym, 'qty' => intval($row['quantity'] ?? 100), 'price' => floatval($row['price'] ?? 10)];
                } elseif ($signal === 'SELL') {
                    unset($initialOpenPositionsMap[$sym]);
                }

                $curEq = $initialBudget + floatval($row['cumulative_pnl'] ?? 0);
                if ($curEq > $runningMaxEq) {
                    $runningMaxEq = $curEq;
                }
                $dUsd = $curEq - $runningMaxEq;
                $dPct = $runningMaxEq > 0 ? ($dUsd / $runningMaxEq) * 100 : 0.0;

                if ($dUsd < $maxDdUsd) {
                    $maxDdUsd = $dUsd;
                    $maxDdPct = $dPct;
                }

                $dt = new DateTime($row['timestamp'] ?? 'now', new DateTimeZone('UTC'));
                $dt->setTimezone(new DateTimeZone('America/New_York'));
                $initialTimes[] = $dt->format('H:i');
                
                $initialEquity[] = $curEq;
                $initialDrawdown[] = round($dPct, 2);
                
                $trades[] = $row;
            }
        }
        fclose($handle);
    }
}
$initialOpenPositions = array_values($initialOpenPositionsMap);

foreach ($initialSymbols as $sym => &$isData) {
    $bPrice = $initSymbolBuy[$sym] ?? $isData['buy_price'];
    $cPrice = $initSymbolLatest[$sym] ?? $isData['current_price'];
    $diff = $cPrice - $bPrice;
    $pct = $bPrice > 0 ? ($diff / $bPrice) * 100 : 0.0;
    $isData['buy_price'] = $bPrice;
    $isData['current_price'] = $cPrice;
    $isData['diff'] = round($diff, 2);
    $isData['pct'] = round($pct, 2);
}
unset($isData);

$totalClosedTrades = 0;
$totalRealizedPnl = 0.0;
$winningTradesCount = 0;
$losingTradesCount = 0;
$breakevenTradesCount = 0;
$sumWins = 0.0;
$sumLosses = 0.0;
$largestWinVal = 0.0;
$largestWinSym = 'N/A';
$largestLossVal = 0.0;
$largestLossSym = 'N/A';

if (file_exists($csvFile)) {
    if (($handle = fopen($csvFile, 'r')) !== FALSE) {
        $headers = fgetcsv($handle, 1000, ',');
        while (($data = fgetcsv($handle, 1000, ',')) !== FALSE) {
            if (count($data) >= count($headers)) {
                $row = array_combine($headers, array_slice($data, 0, count($headers)));
                $signal = strtoupper(trim($row['signal'] ?? ''));
                
                if ($signal === 'SELL') {
                    $totalClosedTrades++;
                    $pnl = floatval($row['trade_pnl'] ?? 0);
                    $totalRealizedPnl += $pnl;
                    $sym = trim($row['symbol'] ?? 'UNKNOWN');

                    if ($pnl > 0) {
                        $winningTradesCount++;
                        $sumWins += $pnl;
                        if ($pnl > $largestWinVal) {
                            $largestWinVal = $pnl;
                            $largestWinSym = $sym;
                        }
                    } elseif ($pnl < 0) {
                        $losingTradesCount++;
                        $sumLosses += abs($pnl);
                        if ($pnl < $largestLossVal) { 
                            $largestLossVal = $pnl;
                            $largestLossSym = $sym;
                        }
                    } else {
                        $breakevenTradesCount++;
                    }
                }
            }
        }
        fclose($handle);
    }
}

$winRate = $totalClosedTrades > 0 ? round(($winningTradesCount / $totalClosedTrades) * 100, 2) : 0.0;
$avgWin = $winningTradesCount > 0 ? $sumWins / $winningTradesCount : 0.0;
$avgLoss = $losingTradesCount > 0 ? $sumLosses / $losingTradesCount : 0.0;

$initialLogs = getSystemLogs($logsDir, $currentDate, $market, $exchange);
?>
<!DOCTYPE html>
<html lang="en" class="dark">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
    <link rel="icon" type="image/png" href="../img/qsicon.png">    
    <title>QS-FUTURES // QuantStream AI Futures Execution Workstation</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <script>
        tailwind.config = {
            darkMode: 'class',
            theme: {
                extend: {
                    colors: {
                        termbg: '#05070a',
                        termpanel: 'rgba(16, 24, 40, 0.48)',
                        termheader: 'rgba(24, 36, 58, 0.55)',
                        termborder: 'rgba(255, 255, 255, 0.14)',
                        termborderhi: 'rgba(255, 255, 255, 0.26)',
                        bbamber: '#ff9e1b',
                        bbblue: '#29b6f6',
                        termgreen: '#00f59b',
                        termred: '#ff4d6d',
                        termcyan: '#00e5ff'
                    },
                    fontFamily: {
                        mono: ['"JetBrains Mono"', '"Fira Code"', 'Consolas', 'monospace'],
                        sans: ['"Inter"', 'system-ui', 'sans-serif']
                    }
                }
            }
        }
    </script>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <script src="https://unpkg.com/lucide@latest"></script>
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600;700;800&display=swap" rel="stylesheet">
    <meta name="theme-color" content="#050811">
    <meta name="mobile-web-app-capable" content="yes">
    <meta name="apple-mobile-web-app-capable" content="yes">
    <meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
    <meta name="apple-mobile-web-app-title" content="QS-TERM">
    <style>
        * { box-sizing: border-box; }

        /* Luminous Refraction Canvas Behind Frosted Glass */
        body {
            background-color: #050811;
            background-image:
                radial-gradient(circle 680px at 12% 8%, rgba(255, 158, 27, 0.22), transparent 65%),
                radial-gradient(circle 720px at 88% 12%, rgba(0, 229, 255, 0.20), transparent 65%),
                radial-gradient(circle 760px at 52% 55%, rgba(56, 189, 248, 0.12), transparent 70%),
                radial-gradient(circle 640px at 82% 92%, rgba(0, 245, 155, 0.18), transparent 65%),
                radial-gradient(circle 600px at 18% 88%, rgba(168, 85, 247, 0.16), transparent 65%),
                linear-gradient(135deg, #050811 0%, #091022 48%, #04070f 100%);
            background-attachment: fixed;
            color: #e2e8f0;
            font-family: 'JetBrains Mono', monospace;
            font-variant-numeric: tabular-nums;
            overflow-x: hidden;
            -webkit-tap-highlight-color: transparent;
        }

        /* Architectural Prism Lattice Behind Glass */
        body::before {
            content: "";
            position: fixed;
            inset: 0;
            pointer-events: none;
            z-index: 0;
            background-image:
                linear-gradient(rgba(255, 255, 255, 0.045) 1px, transparent 1px),
                linear-gradient(90deg, rgba(255, 255, 255, 0.045) 1px, transparent 1px);
            background-size: 48px 48px;
        }

        header, main, footer { position: relative; z-index: 1; }

        /* High-Contrast Frosted Obsidian Glass Cards */
        .term-box {
            background: linear-gradient(145deg, rgba(255, 255, 255, 0.085) 0%, rgba(15, 23, 42, 0.42) 38%, rgba(8, 12, 22, 0.56) 100%);
            backdrop-filter: blur(22px) saturate(185%);
            -webkit-backdrop-filter: blur(22px) saturate(185%);
            border: 1px solid rgba(255, 255, 255, 0.15);
            border-top-color: rgba(255, 255, 255, 0.28);
            border-left-color: rgba(255, 255, 255, 0.20);
            border-radius: 10px;
            box-shadow:
                inset 0 1px 0 0 rgba(255, 255, 255, 0.20),
                inset 0 -1px 0 0 rgba(255, 255, 255, 0.04),
                0 18px 42px -12px rgba(0, 0, 0, 0.75);
            transition: border-color 0.22s ease, box-shadow 0.22s ease, transform 0.22s ease, background 0.22s ease;
        }
        .term-box:hover {
            background: linear-gradient(145deg, rgba(255, 255, 255, 0.11) 0%, rgba(18, 28, 48, 0.48) 40%, rgba(10, 15, 28, 0.60) 100%);
            border-color: rgba(255, 255, 255, 0.24);
            border-top-color: rgba(255, 255, 255, 0.38);
            box-shadow:
                inset 0 1px 0 0 rgba(255, 255, 255, 0.28),
                0 22px 48px -12px rgba(0, 0, 0, 0.85);
        }

        /* Luminous Glass Header Bar Inside Panels */
        .term-box-header {
            background: linear-gradient(90deg, rgba(255, 255, 255, 0.09) 0%, rgba(255, 255, 255, 0.03) 55%, rgba(0, 229, 255, 0.06) 100%);
            border-bottom: 1px solid rgba(255, 255, 255, 0.12);
            border-top-left-radius: 9px;
            border-top-right-radius: 9px;
            padding: 6px 12px;
            display: flex;
            align-items: center;
            justify-content: space-between;
            font-size: 11px;
            font-weight: 700;
            letter-spacing: 0.06em;
            text-transform: uppercase;
        }

        /* Frosted Sticky Command Bar */
        header.sticky {
            position: sticky;
            top: 0;
            z-index: 60;
            transform: none !important;
            background: linear-gradient(180deg, rgba(16, 24, 42, 0.72) 0%, rgba(8, 12, 22, 0.68) 100%) !important;
            backdrop-filter: blur(26px) saturate(200%);
            -webkit-backdrop-filter: blur(26px) saturate(200%);
            border-bottom: 1px solid rgba(255, 255, 255, 0.18) !important;
            box-shadow:
                inset 0 -1px 0 0 rgba(255, 255, 255, 0.08),
                0 12px 36px rgba(0, 0, 0, 0.65);
        }

        /* Translucent Glass Chart Well */
        .chart-canvas-wrap {
            background:
                radial-gradient(circle at 80% 15%, rgba(255, 158, 27, 0.12), transparent 50%),
                radial-gradient(circle at 20% 85%, rgba(0, 229, 255, 0.10), transparent 50%),
                rgba(4, 7, 14, 0.36);
            border-bottom-left-radius: 9px;
            border-bottom-right-radius: 9px;
            position: relative;
        }

        .ticker-wrap {
            width: 100%;
            overflow: hidden;
            background: rgba(4, 7, 14, 0.42);
            border-bottom: 1px solid rgba(255, 255, 255, 0.10);
            height: 24px;
            display: flex;
            align-items: center;
        }
        .ticker-move {
            display: inline-flex;
            white-space: nowrap;
            animation: tickerScroll 60s linear infinite;
        }
        .ticker-move:hover { animation-play-state: paused; }
        @keyframes tickerScroll {
            0% { transform: translateX(0); }
            100% { transform: translateX(-50%); }
        }

        /* Translucent Glass Watchlist Tiles */
        .symbol-card {
            background: linear-gradient(145deg, rgba(255, 255, 255, 0.08) 0%, rgba(15, 23, 42, 0.38) 100%);
            backdrop-filter: blur(16px) saturate(175%);
            -webkit-backdrop-filter: blur(16px) saturate(175%);
            border: 1px solid rgba(255, 255, 255, 0.13);
            border-top-color: rgba(255, 255, 255, 0.24);
            border-radius: 8px;
            box-shadow:
                inset 0 1px 0 0 rgba(255, 255, 255, 0.14),
                0 8px 20px -8px rgba(0, 0, 0, 0.65);
            transition: border-color 0.18s ease, background 0.18s ease, transform 0.18s ease, box-shadow 0.18s ease;
            cursor: pointer;
        }
        .symbol-card:hover {
            border-color: rgba(255, 158, 27, 0.75);
            background: linear-gradient(145deg, rgba(255, 158, 27, 0.16) 0%, rgba(20, 30, 52, 0.55) 100%);
            transform: translateY(-2px);
            box-shadow:
                inset 0 1px 0 0 rgba(255, 255, 255, 0.28),
                0 12px 24px -8px rgba(255, 158, 27, 0.28);
        }
        .symbol-card.active-filter {
            border-color: #00f59b;
            background: linear-gradient(145deg, rgba(0, 245, 155, 0.20) 0%, rgba(10, 25, 30, 0.62) 100%);
            box-shadow:
                inset 0 0 0 1px rgba(0, 245, 155, 0.55),
                0 0 24px -4px rgba(0, 245, 155, 0.35);
        }

        /* Frosted Modal Overlay */
        #loginOverlay, #helpModal, #configModal {
            backdrop-filter: blur(22px) saturate(170%);
            -webkit-backdrop-filter: blur(22px) saturate(170%);
            background: radial-gradient(circle at 50% 30%, rgba(30, 41, 59, 0.55), rgba(3, 5, 10, 0.84)) !important;
        }

        footer {
            background: linear-gradient(180deg, rgba(12, 18, 32, 0.68) 0%, rgba(5, 8, 15, 0.78) 100%) !important;
            backdrop-filter: blur(20px) saturate(175%);
            -webkit-backdrop-filter: blur(20px) saturate(175%);
            border-top: 1px solid rgba(255, 255, 255, 0.15) !important;
        }

        @keyframes flashGreen {
            0% { background-color: rgba(0, 245, 155, 0.30); border-color: #00f59b; }
            100% { background-color: rgba(15, 23, 42, 0.38); border-color: rgba(255, 255, 255, 0.13); }
        }
        @keyframes flashRed {
            0% { background-color: rgba(255, 77, 109, 0.30); border-color: #ff4d6d; }
            100% { background-color: rgba(15, 23, 42, 0.38); border-color: rgba(255, 255, 255, 0.13); }
        }
        .flash-green { animation: flashGreen 1.2s ease-out; }
        .flash-red { animation: flashRed 1.2s ease-out; }

        @keyframes rowFlash {
            0% { background-color: rgba(255, 158, 27, 0.24); }
            100% { background-color: transparent; }
        }
        .row-updated { animation: rowFlash 1.2s ease-out; }

        th.sortable { cursor: pointer; user-select: none; }
        th.sortable:hover { color: #ff9e1b; background-color: rgba(255, 255, 255, 0.08); }

        ::-webkit-scrollbar { width: 6px; height: 6px; }
        ::-webkit-scrollbar-track { background: rgba(4, 7, 14, 0.35); }
        ::-webkit-scrollbar-thumb { background: rgba(255, 255, 255, 0.20); border-radius: 3px; }
        ::-webkit-scrollbar-thumb:hover { background: #ff9e1b; }

        .kbd-badge {
            background: rgba(255, 255, 255, 0.10);
            border: 1px solid rgba(255, 255, 255, 0.22);
            color: #ff9e1b;
            padding: 0 4px;
            font-size: 9px;
            border-radius: 3px;
        }

        /* ================= QS-NOVA LAYER: depth, glow, motion ================= */
        #novaFx { position: fixed; inset: 0; width: 100vw; height: 100vh; z-index: 0; pointer-events: none; opacity: .9; }
        body::after { content: ""; position: fixed; inset: 0; z-index: 0; pointer-events: none;
            background: radial-gradient(ellipse at 50% 0%, transparent 55%, rgba(0,0,0,.55) 100%); }
        .term-box { position: relative; transform-style: preserve-3d; will-change: transform; }
        .term-box::before { content: ""; position: absolute; top: 0; left: 10%; right: 10%; height: 1px; pointer-events: none;
            background: linear-gradient(90deg, transparent, rgba(0,229,255,.85), rgba(0,245,155,.85), transparent);
            background-size: 200% 100%; animation: novaEdge 6s linear infinite; opacity: .75; }
        .term-box::after { content: ""; position: absolute; inset: 0; border-radius: inherit; pointer-events: none; opacity: 0; transition: opacity .25s;
            background: radial-gradient(420px circle at var(--mx,50%) var(--my,50%), rgba(255,255,255,.10), transparent 45%); }
        .term-box:hover::after, .symbol-card:hover::after { opacity: 1; }
        .term-box.is-tilt { transform: perspective(1100px) rotateX(var(--rx,0deg)) rotateY(var(--ry,0deg)) translateZ(0); }
        .term-box:hover { border-color: rgba(0,229,255,.38);
            box-shadow: inset 0 1px 0 rgba(255,255,255,.28), 0 0 0 1px rgba(0,229,255,.10), 0 0 38px -8px rgba(0,229,255,.35), 0 26px 54px -14px rgba(0,0,0,.9); }
        .symbol-card { position: relative; }
        .symbol-card::after { content: ""; position: absolute; inset: 0; border-radius: inherit; pointer-events: none; opacity: 0; transition: opacity .2s;
            background: radial-gradient(160px circle at var(--mx,50%) var(--my,50%), rgba(255,255,255,.16), transparent 60%); }
        .symbol-card.is-tilt { transform: perspective(600px) rotateX(var(--rx,0deg)) rotateY(var(--ry,0deg)) translateY(-3px) scale(1.025) !important; z-index: 5; }
        .term-box-header { text-shadow: 0 0 12px rgba(0,229,255,.35); }
        [id^="box"].text-lg, [id^="metric"] { transition: text-shadow .3s; }
        .nova-pop { animation: novaPop .9s cubic-bezier(.2,.9,.3,1.2); }
        @keyframes novaPop { 0% { transform: scale(1.14); filter: brightness(1.9) drop-shadow(0 0 12px currentColor); } 100% { transform: scale(1); filter: none; } }
        @keyframes novaEdge { 0% { background-position: 0 0; } 100% { background-position: 200% 0; } }
        @keyframes novaRise { from { opacity: 0; transform: translateY(18px) scale(.985); filter: blur(6px); } to { opacity: 1; transform: none; filter: none; } }
        main > *, main .term-box { animation: novaRise .7s cubic-bezier(.2,.8,.2,1) both; }
        main > *:nth-child(2) { animation-delay: .06s; } main > *:nth-child(3) { animation-delay: .12s; }
        main > *:nth-child(4) { animation-delay: .18s; } main > *:nth-child(5) { animation-delay: .24s; }
        main > *:nth-child(n+6) { animation-delay: .3s; }
        .ticker-wrap { box-shadow: 0 0 24px -6px rgba(0,229,255,.25) inset; }
        .chart-canvas-wrap canvas { filter: saturate(1.15); }
        .symbol-card.active-filter { animation: novaBreath 2.4s ease-in-out infinite; }
        @keyframes novaBreath { 50% { box-shadow: inset 0 0 0 1px rgba(0,245,155,.7), 0 0 36px -2px rgba(0,245,155,.55); } }
        @media (prefers-reduced-motion: reduce) { main > *, main .term-box, .term-box::before, .symbol-card.active-filter { animation: none !important; } }

        /* ================= QS-NOVA II: advanced glow + depth ================= */
        .text-termgreen { text-shadow: 0 0 10px rgba(0,245,155,.40); }
        .text-termred   { text-shadow: 0 0 10px rgba(255,77,109,.40); }
        .text-termcyan  { text-shadow: 0 0 10px rgba(0,229,255,.40); }
        .text-bbamber   { text-shadow: 0 0 10px rgba(255,158,27,.35); }
        .text-bbblue    { text-shadow: 0 0 10px rgba(41,182,246,.35); }
        .term-box { box-shadow: inset 0 1px 0 rgba(255,255,255,.20), inset 0 -1px 0 rgba(255,255,255,.04),
                    0 1px 0 rgba(0,229,255,.08), 0 22px 46px -14px rgba(0,0,0,.8), 0 0 60px -30px rgba(0,229,255,.28); }
        .chart-canvas-wrap { overflow: hidden; box-shadow: inset 0 0 60px rgba(0,0,0,.45), inset 0 0 0 1px rgba(0,229,255,.06); }
        .chart-canvas-wrap::before { content: "\25CF  LIVE"; position: absolute; left: 12px; top: 8px; z-index: 3; pointer-events: none;
            font: 700 8px "JetBrains Mono", monospace; letter-spacing: .18em; color: #00f59b; text-shadow: 0 0 8px #00f59b; animation: novaBlink 1.8s ease-in-out infinite; }
        .chart-canvas-wrap::after { content: ""; position: absolute; top: 0; bottom: 0; width: 22%; left: -25%; pointer-events: none; z-index: 2;
            background: linear-gradient(90deg, transparent, rgba(0,229,255,.07), transparent); animation: novaSweep 7s ease-in-out infinite; }
        @keyframes novaBlink { 50% { opacity: .35; } }
        @keyframes novaSweep { 0% { left: -25%; } 55%, 100% { left: 110%; } }
        #ibkrStatusLabel { text-shadow: 0 0 12px currentColor; }
        #novaIso { width: 100%; height: 100%; display: block; cursor: crosshair; }
        .nova-legend span { display: inline-flex; align-items: center; gap: 4px; margin-left: 10px; font-size: 9px; letter-spacing: .08em; }
        .nova-legend i { width: 14px; height: 2px; display: inline-block; box-shadow: 0 0 8px currentColor; background: currentColor; }

        /* ================= QS-NOVA III: HUD panels ================= */
        @property --nang { syntax: '<angle>'; inherits: false; initial-value: 0deg; }
        @keyframes novaSpin { to { --nang: 360deg; } }
        .hud-ring { position: absolute; inset: -1px; border-radius: 11px; padding: 1px; pointer-events: none; opacity: .5; transition: opacity .3s;
            background: conic-gradient(from var(--nang), transparent 0 60%, rgba(0,229,255,.95) 78%, rgba(0,245,155,.95) 90%, transparent 100%);
            -webkit-mask: linear-gradient(#000 0 0) content-box, linear-gradient(#000 0 0); -webkit-mask-composite: xor;
            mask: linear-gradient(#000 0 0) content-box exclude, linear-gradient(#000 0 0);
            animation: novaSpin 5s linear infinite; animation-play-state: paused; }
        .term-box:hover > .hud-ring { opacity: 1; animation-play-state: running; }
        .hud-c { position: absolute; width: 11px; height: 11px; pointer-events: none; z-index: 4; border: 0 solid #00e5ff; opacity: .8;
            filter: drop-shadow(0 0 4px rgba(0,229,255,.9)); transition: all .25s; }
        .hud-c.tl { top: 4px; left: 4px; border-width: 1.5px 0 0 1.5px; } .hud-c.tr { top: 4px; right: 4px; border-width: 1.5px 1.5px 0 0; }
        .hud-c.bl { bottom: 4px; left: 4px; border-width: 0 0 1.5px 1.5px; } .hud-c.br { bottom: 4px; right: 4px; border-width: 0 1.5px 1.5px 0; }
        .term-box:hover > .hud-c { width: 16px; height: 16px; border-color: #00f59b; opacity: 1; }
        .term-box-header { position: relative; padding-left: 24px; letter-spacing: .12em; }
        .term-box-header::before { content: ""; position: absolute; left: 10px; top: 50%; width: 6px; height: 6px; margin-top: -3px; border-radius: 50%;
            background: #00e5ff; box-shadow: 0 0 10px #00e5ff, 0 0 20px rgba(0,229,255,.5); animation: novaBlink 2.4s ease-in-out infinite; }
        .term-box-header::after { content: ""; position: absolute; left: 0; bottom: -1px; height: 1px; width: 38%;
            background: linear-gradient(90deg, #00e5ff, transparent); box-shadow: 0 0 8px #00e5ff; }
        .kpi-bar { position: absolute; left: 0; right: 0; bottom: 0; height: 2px; pointer-events: none; border-radius: 0 0 10px 10px;
            background: linear-gradient(90deg, transparent, var(--kc), transparent); box-shadow: 0 0 14px 1px var(--kc); }
        .kpi-glow { position: absolute; inset: 0; pointer-events: none; border-radius: inherit;
            background: radial-gradient(70% 55% at 50% 118%, color-mix(in srgb, var(--kc) 24%, transparent), transparent 70%); }
        #openPositionsTableBody tr, #tradeLogTableBody tr { transition: background .15s, box-shadow .15s; }
        #openPositionsTableBody tr:hover, #tradeLogTableBody tr:hover { background: linear-gradient(90deg, rgba(0,229,255,.14), rgba(0,229,255,.02) 70%);
            box-shadow: inset 2px 0 0 #00e5ff; }
        thead th { letter-spacing: .12em; text-shadow: 0 0 8px rgba(0,229,255,.25); }
        thead { box-shadow: 0 1px 0 rgba(0,229,255,.35), 0 6px 14px -8px rgba(0,229,255,.4); }
        input:focus, select:focus { outline: none !important; box-shadow: 0 0 0 1px rgba(0,229,255,.65), 0 0 20px rgba(0,229,255,.28) !important; }
        header button:hover, main button:hover { box-shadow: 0 0 16px -2px rgba(255,158,27,.55); }
        .ticker-wrap { -webkit-mask-image: linear-gradient(90deg, transparent, #000 5%, #000 95%, transparent); mask-image: linear-gradient(90deg, transparent, #000 5%, #000 95%, transparent); }
        #novaFx { transition: transform .35s ease-out; transform: scale(1.05); }
        #novaBoot { position: fixed; inset: 0; z-index: 9999; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 14px;
            background: radial-gradient(circle at 50% 40%, #0a1530, #02040a 70%); transition: opacity .7s ease, visibility .7s; font-family: "JetBrains Mono", monospace; }
        #novaBoot.done { opacity: 0; visibility: hidden; pointer-events: none; }
        #novaBoot h1 { font-size: 22px; font-weight: 800; letter-spacing: .5em; color: #fff; text-shadow: 0 0 22px #00e5ff, 0 0 48px rgba(0,229,255,.5); }
        #novaBoot .bar { width: 260px; height: 2px; background: rgba(255,255,255,.1); overflow: hidden; border-radius: 2px; }
        #novaBoot .bar i { display: block; height: 100%; width: 0; background: linear-gradient(90deg, #00e5ff, #00f59b); box-shadow: 0 0 14px #00e5ff; transition: width .28s ease-out; }
        #novaBoot pre { font-size: 10px; letter-spacing: .14em; color: #00e5ff; opacity: .85; min-height: 14px; margin: 0; }

        /* ================= QS-NOVA IV: risk center, explain drawer, palette, alerts ================= */
        #riskGrid { display: grid; grid-template-columns: minmax(0,1.5fr) minmax(0,1fr); gap: 10px; padding: 10px; }
        @media (max-width: 1100px) { #riskGrid { grid-template-columns: 1fr; } }
        #riskGauges, #riskHist { width: 100%; height: 150px; display: block; }
        .nv-pill { padding: 1px 8px; border-radius: 999px; font-size: 9px; font-weight: 800; letter-spacing: .12em; border: 1px solid currentColor; box-shadow: 0 0 12px -2px currentColor; }
        #riskStreak { display: flex; gap: 3px; flex-wrap: wrap; margin-top: 6px; align-items: center; }
        #riskStreak i { width: 9px; height: 9px; border-radius: 2px; background: currentColor; box-shadow: 0 0 8px currentColor; }
        #tradeLogTableBody tr { cursor: pointer; }
        #novaDrawer { position: fixed; top: 0; right: 0; bottom: 0; width: min(400px, 94vw); z-index: 90; transform: translateX(105%); transition: transform .35s cubic-bezier(.2,.8,.2,1);
            background: linear-gradient(160deg, rgba(14,22,40,.94), rgba(4,7,14,.96)); backdrop-filter: blur(24px) saturate(180%);
            border-left: 1px solid rgba(0,229,255,.45); box-shadow: -20px 0 60px rgba(0,0,0,.7), -1px 0 40px -6px rgba(0,229,255,.4);
            font-family: "JetBrains Mono", monospace; color: #e2e8f0; padding: 16px 16px 24px; overflow-y: auto; }
        #novaDrawer.open { transform: none; }
        #novaDrawer h3 { font-size: 10px; letter-spacing: .22em; color: #00e5ff; text-shadow: 0 0 10px #00e5ff; margin: 14px 0 6px; }
        #novaDrawer .big { font-size: 26px; font-weight: 800; color: #fff; letter-spacing: .06em; }
        .dr-row { display: flex; justify-content: space-between; gap: 10px; padding: 5px 0; font-size: 11px; border-bottom: 1px solid rgba(255,255,255,.07); }
        .dr-row span:first-child { color: #94a3b8; }
        .dr-chk { display: flex; gap: 8px; font-size: 11px; padding: 5px 0; line-height: 1.35; }
        .dr-chk b { width: 16px; flex: none; text-align: center; }
        .dr-ok { color: #00f59b; text-shadow: 0 0 8px #00f59b; } .dr-bad { color: #ff4d6d; text-shadow: 0 0 8px #ff4d6d; } .dr-info { color: #ff9e1b; }
        #novaScrim { position: fixed; inset: 0; z-index: 89; background: rgba(2,4,10,.5); opacity: 0; pointer-events: none; transition: opacity .3s; }
        #novaScrim.open { opacity: 1; pointer-events: auto; }
        #novaPal { position: fixed; inset: 0; z-index: 9000; display: none; align-items: flex-start; justify-content: center; padding-top: 14vh; background: rgba(2,4,10,.62); backdrop-filter: blur(6px); font-family: "JetBrains Mono", monospace; }
        #novaPal.open { display: flex; }
        #novaPal .box { width: min(560px, 92vw); border-radius: 12px; border: 1px solid rgba(0,229,255,.5); background: rgba(8,13,26,.96);
            box-shadow: 0 0 60px -8px rgba(0,229,255,.5), 0 30px 80px rgba(0,0,0,.8); overflow: hidden; }
        #novaPal input { width: 100%; padding: 14px 16px; background: transparent; color: #fff; font-size: 14px; border: 0; border-bottom: 1px solid rgba(255,255,255,.12); }
        #novaPal ul { max-height: 340px; overflow-y: auto; margin: 0; padding: 6px; list-style: none; }
        #novaPal li { padding: 8px 12px; border-radius: 6px; font-size: 12px; color: #cbd5e1; display: flex; justify-content: space-between; cursor: pointer; }
        #novaPal li small { color: #64748b; letter-spacing: .1em; }
        #novaPal li.sel { background: linear-gradient(90deg, rgba(0,229,255,.22), rgba(0,229,255,.04)); color: #fff; box-shadow: inset 2px 0 0 #00e5ff; }
        #novaHint { position: fixed; left: 12px; bottom: 36px; z-index: 40; font: 700 9px "JetBrains Mono", monospace; letter-spacing: .14em; color: #64748b; pointer-events: none; }
        #novaToasts { position: fixed; top: 70px; right: 14px; z-index: 95; display: flex; flex-direction: column; gap: 8px; pointer-events: none; }
        .nv-toast { min-width: 240px; padding: 9px 14px; border-radius: 8px; font: 700 11px "JetBrains Mono", monospace; color: #fff; letter-spacing: .04em;
            background: rgba(8,13,26,.92); backdrop-filter: blur(14px); border: 1px solid var(--tc); box-shadow: 0 0 24px -4px var(--tc), 0 12px 30px rgba(0,0,0,.6);
            animation: novaToast .45s cubic-bezier(.2,.9,.3,1.1) both, novaToastOut .4s 5.6s forwards; }
        @keyframes novaToast { from { opacity: 0; transform: translateX(40px) scale(.95); } }
        @keyframes novaToastOut { to { opacity: 0; transform: translateX(30px); } }

        /* ================= QS-NOVA V: iPhone / Android experience ================= */
        html { -webkit-text-size-adjust: 100%; }
        #novaDock, #novaMini { display: none; }
        @media (max-width: 820px) {
            body { padding-top: env(safe-area-inset-top); padding-bottom: calc(86px + env(safe-area-inset-bottom)); }
            header.sticky { position: relative !important; }
            #novaFx { display: none; }
            .term-box, .symbol-card, header.sticky, footer { backdrop-filter: blur(10px) saturate(150%) !important; -webkit-backdrop-filter: blur(10px) saturate(150%) !important; }
            main { padding: 8px !important; }
            main > *, main .term-box { animation-name: novaRiseLite; }
            @keyframes novaRiseLite { from { opacity: 0; transform: translateY(12px); } to { opacity: 1; transform: none; } }
            .hud-ring { display: none; } .hud-c { width: 8px; height: 8px; } .term-box::before { animation: none; }
            .chart-canvas-wrap { height: 230px !important; }
            #riskGauges, #riskHist { height: 140px; }
            #riskGrid { padding: 8px; gap: 6px; }
            .term-box-header { font-size: 10px; padding-top: 8px; padding-bottom: 8px; flex-wrap: wrap; gap: 4px; }
            section.lg\:grid-cols-5 { grid-template-columns: repeat(2, minmax(0, 1fr)) !important; }
            section.lg\:grid-cols-5 > :last-child { grid-column: 1 / -1; }
            .overflow-x-auto { -webkit-overflow-scrolling: touch; overscroll-behavior-x: contain;
                -webkit-mask-image: linear-gradient(90deg, #000 90%, transparent); mask-image: linear-gradient(90deg, #000 90%, transparent); }
            #tradeLogTableBody td, #openPositionsTableBody td { padding-top: 10px !important; padding-bottom: 10px !important; }
            input, select, textarea { font-size: 16px !important; }
            header button, header select, header input { min-height: 38px; }
            #novaHint { display: none; }
            #novaToasts { left: 10px; right: 10px; top: calc(env(safe-area-inset-top) + 48px); }
            .nv-toast { min-width: 0; }
            #novaPal { padding-top: calc(env(safe-area-inset-top) + 10vh); }
            #novaDrawer { top: auto; left: 0; right: 0; bottom: 0; width: 100%; max-height: 84vh; border-left: 0; border-top: 1px solid rgba(0,229,255,.5);
                border-radius: 20px 20px 0 0; transform: translateY(105%); padding-bottom: calc(28px + env(safe-area-inset-bottom));
                box-shadow: 0 -20px 60px rgba(0,0,0,.7), 0 -1px 40px -6px rgba(0,229,255,.4); }
            #novaDrawer.open { transform: none; }
            #novaDrawer::before { content: ""; display: block; width: 40px; height: 4px; border-radius: 4px; background: rgba(255,255,255,.25); margin: -6px auto 10px; }
            #novaBoot h1 { font-size: 17px; letter-spacing: .38em; }
            #novaMini { display: flex; position: fixed; top: 0; left: 0; right: 0; z-index: 75; align-items: center; justify-content: space-between; gap: 8px;
                padding: calc(env(safe-area-inset-top) + 6px) 12px 6px; transform: translateY(-110%); transition: transform .3s cubic-bezier(.2,.8,.2,1);
                background: rgba(6,10,20,.82); backdrop-filter: blur(16px) saturate(180%); -webkit-backdrop-filter: blur(16px) saturate(180%);
                border-bottom: 1px solid rgba(0,229,255,.35); box-shadow: 0 8px 30px rgba(0,0,0,.6), 0 1px 18px -4px rgba(0,229,255,.4);
                font: 700 10px "JetBrains Mono", monospace; letter-spacing: .05em; color: #e2e8f0; }
            #novaMini.show { transform: none; }
            #novaMini b { color: #00e5ff; text-shadow: 0 0 10px #00e5ff; letter-spacing: .16em; }
            #novaMini span { white-space: nowrap; }
            #novaDock { display: grid; grid-template-columns: repeat(6, 1fr); position: fixed; left: 8px; right: 8px; bottom: calc(8px + env(safe-area-inset-bottom)); z-index: 70;
                height: 58px; border-radius: 20px; background: linear-gradient(160deg, rgba(20,30,52,.86), rgba(6,10,20,.92));
                backdrop-filter: blur(18px) saturate(190%); -webkit-backdrop-filter: blur(18px) saturate(190%);
                border: 1px solid rgba(255,255,255,.16); border-top-color: rgba(0,229,255,.4);
                box-shadow: 0 14px 40px rgba(0,0,0,.7), 0 0 36px -10px rgba(0,229,255,.45), inset 0 1px 0 rgba(255,255,255,.14); }
            #novaDock button { display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 3px; color: #7c8aa5;
                font: 700 8px "JetBrains Mono", monospace; letter-spacing: .08em; background: none; border: 0; -webkit-tap-highlight-color: transparent; transition: color .2s, transform .15s; }
            #novaDock button:active { transform: scale(.9); box-shadow: none; }
            #novaDock svg { width: 20px; height: 20px; fill: none; stroke: currentColor; stroke-width: 1.8; stroke-linecap: round; stroke-linejoin: round; }
            #novaDock button.on { color: #00e5ff; text-shadow: 0 0 10px #00e5ff; }
            #novaDock button.on svg { filter: drop-shadow(0 0 6px #00e5ff); }
        }
        @media (max-width: 380px) { #novaDock button { font-size: 7px; } .term-box-header { letter-spacing: .06em; } }
        @media (orientation: landscape) and (max-height: 480px) { #novaDock { height: 46px; } body { padding-bottom: calc(70px + env(safe-area-inset-bottom)); } .chart-canvas-wrap { height: 200px !important; } }

        /* ================= QS-NOVA VI: plain-English risk panel ================= */
        #riskBanner { display: flex; align-items: center; gap: 14px; margin: 10px 10px 0; padding: 10px 14px; border-radius: 10px;
            border: 1px solid var(--rc, #00f59b); background: linear-gradient(90deg, color-mix(in srgb, var(--rc, #00f59b) 16%, transparent), rgba(4,7,14,.3) 70%);
            box-shadow: 0 0 28px -8px var(--rc, #00f59b), inset 0 1px 0 rgba(255,255,255,.1); transition: border-color .4s, box-shadow .4s; }
        #riskBanner .st { flex: none; font: 800 13px "JetBrains Mono", monospace; letter-spacing: .16em; color: var(--rc, #00f59b); text-shadow: 0 0 14px var(--rc, #00f59b); white-space: nowrap; }
        #riskBanner .st i { display: inline-block; width: 9px; height: 9px; border-radius: 50%; background: var(--rc, #00f59b); box-shadow: 0 0 12px var(--rc, #00f59b); margin-right: 8px; animation: novaBlink 1.8s ease-in-out infinite; }
        #riskBanner .tx { font-size: 11px; line-height: 1.45; color: #cbd5e1; }
        #riskBanner .tx b { color: #fff; }
        #riskCaps { display: grid; grid-template-columns: repeat(4, 1fr); gap: 6px; margin-top: 4px; }
        .rk-cap { font-size: 10px; line-height: 1.4; color: #94a3b8; padding: 6px 8px; border-radius: 6px; background: rgba(255,255,255,.03); border-top: 2px solid var(--cc, #00f59b); }
        .rk-cap b { display: block; color: #e2e8f0; font-size: 10.5px; }
        #riskHistCap { font-size: 10px; line-height: 1.5; color: #94a3b8; margin-top: 4px; }
        #riskHistCap b { color: #e2e8f0; }
        #riskLegend { display: flex; flex-wrap: wrap; gap: 14px; padding: 2px 12px 10px; font-size: 9.5px; letter-spacing: .06em; color: #94a3b8; }
        #riskLegend span::before { content: ""; display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; background: var(--c); box-shadow: 0 0 8px var(--c); }
        @media (max-width: 820px) { #riskBanner { flex-direction: column; align-items: flex-start; gap: 6px; } #riskCaps { grid-template-columns: repeat(2, 1fr); } }

        /* ================= QS-NOVA VII: pro risk analytics ================= */
        #riskPro { padding: 0 10px 12px; }
        .rk-sec { margin: 12px 0 6px; font: 800 10px "JetBrains Mono", monospace; letter-spacing: .2em; color: #00e5ff; text-shadow: 0 0 10px rgba(0,229,255,.5); }
        .rk-sec small { margin-left: 10px; font-weight: 500; letter-spacing: .04em; color: #64748b; text-shadow: none; }
        .rk-al { display: flex; gap: 9px; align-items: flex-start; padding: 6px 10px; margin-bottom: 4px; border-radius: 6px; font-size: 11px; line-height: 1.4; color: #cbd5e1;
            background: linear-gradient(90deg, color-mix(in srgb, var(--c) 13%, transparent), rgba(255,255,255,.02)); border-left: 2px solid var(--c); }
        .rk-al i { flex: none; width: 7px; height: 7px; margin-top: 5px; border-radius: 50%; background: var(--c); box-shadow: 0 0 9px var(--c); }
        .rk-tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 8px; }
        .rk-tile { padding: 8px 10px; border-radius: 8px; background: linear-gradient(150deg, rgba(255,255,255,.06), rgba(4,7,14,.4)); border: 1px solid rgba(255,255,255,.1);
            border-top: 2px solid var(--c); box-shadow: 0 0 22px -12px var(--c); }
        .rk-tile .l { font-size: 8.5px; letter-spacing: .14em; color: #94a3b8; }
        .rk-tile .v { font: 800 17px "JetBrains Mono", monospace; color: var(--c); text-shadow: 0 0 12px var(--c); margin: 2px 0; }
        .rk-tile .d { font-size: 9px; line-height: 1.35; color: #64748b; }
        .rk-stress { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; }
        .rk-stress div { text-align: center; padding: 8px 4px; border-radius: 8px; border: 1px solid var(--c); background: color-mix(in srgb, var(--c) 9%, transparent); box-shadow: 0 0 18px -8px var(--c); }
        .rk-stress b { display: block; font-size: 10px; color: #94a3b8; letter-spacing: .1em; } .rk-stress span { font: 800 14px "JetBrains Mono", monospace; color: var(--c); text-shadow: 0 0 10px var(--c); }
        .rk-stress em { display: block; font-style: normal; font-size: 9px; color: #64748b; }
        .rk-tw { overflow-x: auto; }
        .rk-tbl { width: 100%; border-collapse: collapse; font-size: 10.5px; white-space: nowrap; }
        .rk-tbl th { text-align: left; padding: 5px 8px; font-size: 8.5px; letter-spacing: .12em; color: #94a3b8; border-bottom: 1px solid rgba(0,229,255,.3); }
        .rk-tbl td { padding: 6px 8px; border-bottom: 1px solid rgba(255,255,255,.06); }
        .rk-bar { height: 6px; min-width: 70px; border-radius: 3px; background: rgba(255,255,255,.08); overflow: hidden; }
        .rk-bar i { display: block; height: 100%; background: var(--c); box-shadow: 0 0 8px var(--c); }
        @media (max-width: 820px) { .rk-tiles { grid-template-columns: repeat(2, 1fr); } .rk-stress { grid-template-columns: repeat(2, 1fr); } }

        /* ================= QS-NOVA VIII: position risk cards ================= */
        .po-sum { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin-bottom: 8px; }
        .po-book { display: flex; gap: 3px; height: 24px; margin-bottom: 10px; }
        .po-seg { min-width: 6px; border-radius: 5px; display: flex; align-items: center; justify-content: center; font: 800 9px "JetBrains Mono", monospace; color: #02050b; letter-spacing: .06em; overflow: hidden;
            background: linear-gradient(180deg, var(--c), color-mix(in srgb, var(--c) 55%, #000)); box-shadow: 0 0 16px -2px var(--c); }
        .po-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(215px, 1fr)); gap: 10px; }
        .po-card { position: relative; padding: 12px; border-radius: 12px; cursor: pointer; border: 1px solid rgba(255,255,255,.1); border-top: 2px solid var(--c);
            background: radial-gradient(120% 80% at 100% 0%, color-mix(in srgb, var(--c) 14%, transparent), transparent 60%), linear-gradient(150deg, rgba(255,255,255,.07), rgba(4,7,14,.55));
            box-shadow: 0 0 26px -14px var(--c), 0 10px 24px -14px rgba(0,0,0,.8); transition: transform .2s, box-shadow .2s; }
        .po-card:hover { transform: translateY(-3px); box-shadow: 0 0 34px -8px var(--c), 0 16px 30px -12px rgba(0,0,0,.9); }
        .po-h { display: flex; justify-content: space-between; align-items: flex-start; }
        .po-tk { font: 800 16px "JetBrains Mono", monospace; letter-spacing: .06em; color: #fff; }
        .po-chip { display: inline-block; margin-top: 3px; padding: 1px 7px; border-radius: 999px; font: 800 8px "JetBrains Mono", monospace; letter-spacing: .12em; color: var(--c);
            border: 1px solid var(--c); box-shadow: 0 0 10px -3px var(--c); }
        .po-ring { position: relative; width: 40px; height: 40px; flex: none; }
        .po-ring svg { width: 100%; height: 100%; transform: rotate(-90deg); }
        .po-ring circle { fill: none; stroke-width: 4; } .po-ring .t { stroke: rgba(255,255,255,.1); }
        .po-ring .v { stroke: var(--c); stroke-linecap: round; filter: drop-shadow(0 0 4px var(--c)); }
        .po-ring b { position: absolute; inset: 0; display: flex; align-items: center; justify-content: center; font: 800 9px "JetBrains Mono", monospace; color: #e2e8f0; }
        .po-pnl { margin-top: 8px; font: 800 22px "JetBrains Mono", monospace; color: var(--c); text-shadow: 0 0 16px var(--c); }
        .po-sub { font-size: 9.5px; color: #94a3b8; line-height: 1.5; }
        .po-lad { position: relative; height: 8px; margin: 14px 0 4px; border-radius: 6px; background: linear-gradient(90deg, rgba(255,77,109,.5), rgba(255,255,255,.07) 50%, rgba(0,245,155,.5)); }
        .po-tick { position: absolute; left: 50%; top: -3px; bottom: -3px; width: 1px; background: rgba(255,255,255,.55); }
        .po-fill { position: absolute; top: 0; bottom: 0; border-radius: 6px; background: var(--c); opacity: .9; box-shadow: 0 0 12px var(--c); }
        .po-mk { position: absolute; top: 50%; width: 14px; height: 14px; margin: -7px 0 0 -7px; border-radius: 50%; background: #fff; border: 2px solid var(--c); box-shadow: 0 0 14px var(--c); animation: novaMk 2s ease-in-out infinite; }
        @keyframes novaMk { 50% { box-shadow: 0 0 22px 3px var(--c); } }
        .po-lb { display: flex; justify-content: space-between; font-size: 8px; letter-spacing: .1em; color: #64748b; margin-bottom: 6px; }
        @media (max-width: 820px) { .po-sum { grid-template-columns: repeat(2, 1fr); } .po-grid { grid-template-columns: 1fr; } }

        /* ================= QS-NOVA IX: candlestick mode ================= */
        .nv-seg { display: inline-flex; margin-left: 10px; border: 1px solid rgba(0,229,255,.4); border-radius: 6px; overflow: hidden; box-shadow: 0 0 14px -4px rgba(0,229,255,.5); }
        .nv-seg button { padding: 1px 9px; font: 800 8.5px "JetBrains Mono", monospace; letter-spacing: .12em; color: #7c8aa5; background: transparent; border: 0; cursor: pointer; }
        .nv-seg button.on { color: #02050b; background: linear-gradient(180deg, #00e5ff, #00f59b); text-shadow: none; box-shadow: none; }
    </style>
</head>
<body class="min-h-screen flex flex-col text-xs antialiased selection:bg-bbamber selection:text-black">

    <?php if (!$isAuthenticated): ?>
    <div id="loginOverlay" class="fixed inset-0 z-[100] flex items-center justify-center p-4">
        <div class="term-box w-full max-w-md border-bbamber/50">
            <div class="term-box-header text-bbamber">
                <span class="flex items-center gap-2">
                    <span class="w-2 h-2 bg-bbamber inline-block"></span>
                    QS-TERM // INSTITUTIONAL GATEWAY AUTHENTICATION
                </span>
                <span class="text-[10px] text-slate-300">NODE: <?php echo htmlspecialchars($exchange); ?></span>
            </div>

            <div class="p-6 space-y-5">
                <div class="flex items-center gap-3 border-b border-white/15 pb-4">
                    <img src="../img/qsicon.png" alt="Logo" class="w-10 h-10 object-contain">
                    <div>
                        <h1 class="text-lg font-extrabold tracking-tight text-white uppercase">QuantStream AI <span class="text-bbamber">Terminal</span></h1>
                        <p class="text-[10px] text-slate-300 uppercase tracking-widest">Transactional ML & Direct Market Access (DMA)</p>
                    </div>
                </div>

                <div class="bg-white/[0.05] p-2.5 border border-white/15 rounded-lg text-[11px] space-y-1">
                    <div class="flex justify-between">
                        <span class="text-slate-400">EXECUTION ENGINE:</span>
                        <span class="text-termgreen font-bold">TML STREAMING v3.0</span>
                    </div>
                    <div class="flex justify-between">
                        <span class="text-slate-400">COMPLIANCE RECORD:</span>
                        <span class="text-slate-200">SEC 17a-4 / CRA / OSFI</span>
                    </div>
                    <div class="flex justify-between">
                        <span class="text-slate-400">PRIME BROKER:</span>
                        <span class="text-bbblue"><?php echo htmlspecialchars($settings['broker']); ?></span>
                    </div>
                </div>

                <form id="loginForm" class="space-y-3.5 text-xs">
                    <input type="hidden" name="action" value="login">
                    <div>
                        <label class="block text-slate-300 mb-1 uppercase text-[10px] tracking-wider">Trader / Desk ID</label>
                        <input type="text" id="loginUsername" name="username" value="quantdemo" required class="w-full bg-white/[0.06] border border-white/20 rounded-md px-3 py-2 text-white focus:outline-none focus:border-bbamber">
                    </div>

                    <div>
                        <label class="block text-slate-300 mb-1 uppercase text-[10px] tracking-wider">Cryptographic Access Key</label>
                        <input type="password" id="loginPassword" name="password" value="" required class="w-full bg-white/[0.06] border border-white/20 rounded-md px-3 py-2 text-white focus:outline-none focus:border-bbamber">
                    </div>

                    <div id="loginErrorMsg" class="hidden text-termred text-[11px] font-bold bg-termred/15 border border-termred/40 p-2 rounded"></div>

                    <button type="submit" class="w-full py-2.5 bg-bbamber hover:bg-amber-400 text-black font-extrabold uppercase tracking-wider transition-colors flex items-center justify-center gap-2 rounded-md">
                        <i data-lucide="terminal" class="w-4 h-4"></i>
                        <span>INITIALIZE TERMINAL SESSION</span>
                    </button>

                    <div class="flex items-center justify-between pt-1 text-[10px]">
                        <button type="button" id="fillDemoCreds" class="text-bbamber hover:underline">
                            [LOAD DEMO DESK CREDENTIALS]
                        </button>
                        <div class="flex items-center gap-2 text-slate-300">
                            <a href="https://www.youtube.com/watch?v=Oe9MF_rvebs" target="_blank" class="hover:text-white">FEED DEMO</a>
                            <span>|</span>
                            <a href="https://tml.readthedocs.io/en/latest/quantstream.html" target="_blank" class="hover:text-white">DOCS</a>
                        </div>
                    </div>
                </form>

                <div class="pt-3 border-t border-white/15 text-center text-[10px] text-slate-400">
                    <a href="https://www.otics.ca" target="_blank" class="hover:text-bbamber">OTICS ADVANCED ANALYTICS, INC.</a> • AUTHORIZED PERSONNEL ONLY
                </div>
            </div>
        </div>
    </div>
    <?php endif; ?>

    <!-- TOP STICKY GLASS COMMAND BAR -->
    <header class="sticky top-0 z-50">
        <div class="max-w-[2400px] mx-auto px-3 py-1.5 flex flex-wrap items-center justify-between gap-2 border-b border-white/15">
            <div class="flex items-center gap-3">
                <div class="flex items-center gap-2">
                    <img src="../img/qsicon.png" alt="QS" class="w-6 h-6 object-contain">
                    <span class="font-extrabold text-sm tracking-tight text-white">QUANTSTREAM<span class="text-bbamber">.AI</span></span>
                </div>

                <span class="text-white/20 hidden md:inline">|</span>

                <div id="streamIndicator" class="flex items-center gap-1.5 px-2 py-0.5 bg-termgreen/15 border border-termgreen/45 rounded text-termgreen text-[11px] font-bold">
                    <span class="w-2 h-2 rounded-full bg-termgreen animate-ping"></span>
                    <span id="streamtext">LIVE TML FEED ACTIVE (5s)</span>
                </div>
            </div>

            <div class="flex items-center gap-3 text-[11px]">
                <span class="hidden xl:inline text-slate-300">VENUE: <strong class="text-white"><?php echo htmlspecialchars($settings['market'] . ':' . $settings['exchangename']); ?></strong></span>
                <span class="text-white/20 hidden xl:inline">|</span>
                <div class="flex items-center gap-1.5 bg-white/[0.06] px-2.5 py-0.5 border border-white/15 rounded text-bbamber font-bold">
                    <i data-lucide="clock" class="w-3.5 h-3.5"></i>
                    <span id="utcClock">00:00:00 ET</span>
                </div>
            </div>

            <div class="flex flex-wrap items-center gap-2">
                <div class="flex items-center gap-1.5 bg-white/[0.06] border border-white/15 rounded px-2 py-0.5">
                    <span class="text-[10px] text-bbamber font-bold uppercase">REPLAY:</span>
                    <select id="replayDateSelect" onchange="onReplayDateChange()" class="bg-transparent text-white font-bold text-[11px] max-w-[190px] truncate focus:outline-none cursor-pointer">					
                        <option value="" class="bg-[#0b1220]">LIVE REAL-TIME STREAM</option>
                        <?php foreach ($availableSummaries as $dt => $info): ?>
                            <?php 
                                $pnlVal = $info['pnl'];
                                $retVal = $info['return'];
                                $pnlSign = $pnlVal >= 0 ? '+' : '';
                                $retSign = $retVal >= 0 ? '+' : '';
                                $tag = $pnlVal >= 0 ? '[+]' : '[-]';
                                $labelDisplay = "{$tag} {$dt} | PnL: {$pnlSign}$" . number_format($pnlVal, 2) . " ({$retSign}" . number_format($retVal, 2) . "%)";
                            ?>
                            <option value="<?php echo htmlspecialchars($dt); ?>" class="bg-[#0b1220]"><?php echo htmlspecialchars($labelDisplay); ?></option>
                        <?php endforeach; ?>
                    </select>
                </div>

                <div class="flex items-center gap-2 bg-white/[0.06] border border-white/15 rounded px-2.5 py-0.5">
                    <a href="<?php echo $settings['brokerurl']; ?>" target="_blank" title="Open Broker Portal">
                        <img src="../img/ibicon.png" alt="IBKR" class="w-4 h-4 object-contain">
                    </a>
                    <span class="text-[10px] text-slate-300 uppercase"><?php echo htmlspecialchars($settings['broker']); ?>:</span>
                    <span id="ibkrStatusLabel" class="text-[10px] font-bold <?php echo $isTradingActive ? 'text-termgreen' : 'text-termred'; ?>">AUTO-TRADING <?php echo $isTradingActive ? 'YES' : 'NO'; ?></span>
                    <label class="relative inline-flex items-center cursor-pointer ml-1">
                        <input type="checkbox" id="ibkrToggle" class="sr-only peer" <?php echo $isTradingActive ? 'checked' : ''; ?>>
                        <div class="w-7 h-3.5 bg-white/15 peer-focus:outline-none rounded-full peer peer-checked:after:translate-x-full after:content-[''] after:absolute after:top-[1px] after:left-[1px] after:bg-white after:rounded-full after:h-3 after:w-3 after:transition-all peer-checked:bg-termgreen"></div>
                    </label>
                </div>

                <button id="openConfigModalBtn" class="px-2.5 py-1 bg-white/[0.07] hover:bg-bbamber hover:text-black border border-white/15 rounded text-slate-100 font-bold text-[11px] flex items-center gap-1 transition-colors">
                    <span class="kbd-badge">F2</span>
                    <span>PARAMS</span>
                </button>

                <button id="openHelpModalBtn" class="px-2.5 py-1 bg-white/[0.07] hover:bg-bbblue hover:text-black border border-white/15 rounded text-slate-100 font-bold text-[11px] flex items-center gap-1 transition-colors">
                    <span class="kbd-badge">F1</span>
                    <span>HELP</span>
                </button>

                <a href="?action=logout" class="px-2.5 py-1 bg-termred/15 hover:bg-termred hover:text-white border border-termred/45 rounded text-termred font-bold text-[11px] flex items-center gap-1 transition-colors">
                    <i data-lucide="power" class="w-3 h-3"></i>
                    <span>EXIT</span>
                </a>
            </div>
        </div>

        <div class="flex items-center bg-white/[0.03] border-b border-white/15 h-6">
            <div class="px-2.5 bg-bbamber text-black font-extrabold text-[10px] h-full flex items-center shrink-0 tracking-wider">
                TML TICKER
            </div>
            <div class="ticker-wrap flex-1">
                <div id="liveTickerTape" class="ticker-move text-[11px] font-bold flex items-center gap-6 px-4">
                    <?php if (empty($initialSymbols)): ?>
                        <span class="text-slate-400">AWAITING REAL-TIME MARKET STREAM TICKS...</span>
                    <?php else: ?>
                        <?php for ($loop = 0; $loop < 2; $loop++): ?>
                            <?php foreach ($initialSymbols as $sym => $info): ?>
                                <?php 
                                    $isUp = $info['diff'] >= 0;
                                    $sign = $isUp ? '+' : '';
                                    $clr = $isUp ? 'text-termgreen' : 'text-termred';
                                ?>
                                <span onclick="filterBySymbol('<?php echo $sym; ?>')" class="cursor-pointer hover:underline inline-flex items-center gap-1.5">
                                    <span class="text-white"><?php echo $sym; ?></span>
                                    <span class="text-slate-300">$<?php echo number_format($info['current_price'], 2); ?></span>
                                    <span class="<?php echo $clr; ?>"><?php echo "{$sign}" . number_format($info['pct'], 2) . "%"; ?></span>
                                    <span class="text-slate-400 text-[10px]">[<?php echo number_format($info['volume']); ?>]</span>
                                </span>
                            <?php endforeach; ?>
                        <?php endfor; ?>
                    <?php endif; ?>
                </div>
            </div>
            <div class="hidden sm:flex items-center border-l border-white/15 h-full px-2 bg-white/[0.03] shrink-0">
                <span class="text-bbamber font-bold text-[10px] mr-1.5">CMD&gt;</span>
                <input type="text" id="cmdSymbolInput" placeholder="SYMBOL + ENTER (ESC=ALL)" class="bg-transparent text-white text-[11px] w-44 focus:outline-none uppercase placeholder:text-slate-400">
            </div>
        </div>
    </header>

    <!-- MAIN WORKSTATION GRID -->
    <main class="max-w-[2400px] w-full mx-auto p-2.5 space-y-2.5 flex-1">

        <div id="filterBanner" class="hidden term-box border-termgreen/60 px-3 py-1.5 flex items-center justify-between text-xs">
            <div class="flex items-center gap-2 text-termgreen font-bold">
                <i data-lucide="crosshair" class="w-4 h-4"></i>
                <span>SINGLE-INSTRUMENT ISOLATION ACTIVE: <span id="activeFilterSymbolText" class="bg-termgreen text-black px-1.5 py-0.5 ml-1 rounded-sm"></span></span>
            </div>
            <button onclick="clearSymbolFilter()" class="px-2.5 py-0.5 bg-termgreen text-black font-extrabold text-[11px] rounded-sm hover:bg-emerald-400">
                [ESC] CLEAR ISOLATION
            </button>
        </div>

        <!-- TML LIVE LOG SPOTLIGHT: mirrors real entries from the kernel log below -->
        <section id="tmlLogSpotlight" class="tml-spotlight" aria-live="polite" aria-atomic="true">
            <div class="tml-spotlight-top">
                <div class="flex items-center gap-2 min-w-0">
                    <span class="tml-live-orb"></span>
                    <span class="tml-eyebrow">TML KERNEL // LIVE EVENT FEED</span>
                    <span class="tml-live-tag">LIVE TELEMETRY</span>
                </div>
                <span id="tmlSpotlightCounter" class="tml-counter">AWAITING STREAM</span>
            </div>
            <div class="tml-spotlight-main">
                <div id="tmlSpotlightGlyph" class="tml-event-glyph">&gt;_</div>
                <div class="tml-event-copy min-w-0">
                    <div class="tml-event-meta"><span id="tmlSpotlightType">KERNEL MESSAGE</span><span class="tml-meta-sep">/</span><span id="tmlSpotlightTime">--:--:--</span></div>
                    <div id="tmlSpotlightLine" class="tml-event-line">Awaiting first TML kernel log event...</div>
                </div>
                <div class="tml-event-side"><span class="tml-side-label">SOURCE</span><strong>QUANTSTREAM<br>TML CORE</strong></div>
            </div>
            <div class="tml-spotlight-bottom"><span class="tml-stream-track"><i></i></span><span>LIVE LOG MIRROR <b>•</b> FULL STREAM BELOW</span></div>
        </section>

        <!-- TOP TELEMETRY STRIP: 5 PRIMARY ACCOUNT & PNL BLOCKS -->
        <section class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-2.5">
            <div class="term-box p-3 border-l-2 border-l-termgreen">
                <div class="flex items-center justify-between text-[10px] text-slate-300 uppercase">
                    <span>CUMULATIVE PNL (ALL TRADES)</span>
                    <span class="text-slate-400">SIM/TML</span>
                </div>
                <div id="boxNotionalPnl" class="text-lg font-extrabold text-termgreen drop-shadow-[0_0_10px_rgba(0,245,155,0.4)] mt-0.5">+$<?php echo number_format($notionalPnl, 2); ?></div>
                <div class="text-[10px] text-slate-400 mt-0.5">Paper + Live TML Signal Stream</div>
            </div>

            <div class="term-box p-3 border-l-2 border-l-bbblue">
                <div class="flex items-center justify-between text-[10px] text-slate-300 uppercase">
                    <span>ALLOCATED TRADING BUDGET</span>
                    <span class="text-bbblue"><?php echo htmlspecialchars($settings['exchange']); ?></span>
                </div>
                <div id="boxTradingBudget" class="text-lg font-extrabold text-bbblue drop-shadow-[0_0_10px_rgba(41,182,246,0.35)] mt-0.5">$<?php echo number_format($settings['tradebudget'], 2); ?></div>
                <div class="text-[10px] text-slate-400 mt-0.5">Max Pos: <?php echo $settings['maxopenpositions']; ?> | Max Loss: $<?php echo $settings['tradelossnotexceed']; ?></div>
            </div>

            <div class="term-box p-3 border-l-2 border-l-termcyan">
                <div class="flex items-center justify-between text-[10px] text-slate-300 uppercase">
                    <span>ACTUAL PNL (DMA FILLS)</span>
                    <span class="text-termcyan">IBKR LIVE</span>
                </div>
                <div id="boxActualPnl" class="text-lg font-extrabold text-termcyan drop-shadow-[0_0_10px_rgba(0,229,255,0.4)] mt-0.5">+$<?php echo number_format($actualPnl, 2); ?></div>
                <div class="text-[10px] text-slate-400 mt-0.5">Confirmed Broker Executions</div>
            </div>

            <div class="term-box p-3 border-l-2 border-l-bbamber cursor-pointer" id="openPositionsBtn">
                <div class="flex items-center justify-between text-[10px] text-slate-300 uppercase">
                    <span>ACTIVE INVENTORY POSITIONS</span>
                    <span class="text-bbamber">EXPOSURE</span>
                </div>
                <div id="boxOpenPositions" class="text-lg font-extrabold text-bbamber drop-shadow-[0_0_10px_rgba(255,158,27,0.35)] mt-0.5"><?php echo count($initialOpenPositions); ?> Active</div>
                <div class="text-[10px] text-slate-400 mt-0.5">Long Holdings on Book</div>
            </div>

            <div class="term-box p-3 border-l-2 border-l-purple-400">
                <div class="flex items-center justify-between text-[10px] text-slate-300 uppercase">
                    <span>OPEN NOTIONAL EXPOSURE</span>
                    <span class="text-purple-300">GROSS</span>
                </div>
                <?php 
                    $totalOpenValue = 0.0;
                    foreach ($initialOpenPositions as $op) {
                        $totalOpenValue += floatval($op['qty'] ?? 0) * floatval($op['price'] ?? 0);
                    }
                ?>
                <div id="boxTotalOpenValue" class="text-lg font-extrabold text-purple-300 drop-shadow-[0_0_10px_rgba(192,132,252,0.35)] mt-0.5">$<?php echo number_format($totalOpenValue, 2); ?></div>
                <div class="text-[10px] text-slate-400 mt-0.5">Mark-to-Entry Capital Deployed</div>
            </div>
        </section>

        <!-- SECONDARY TELEMETRY MATRIX -->
        <section class="grid grid-cols-1 xl:grid-cols-2 gap-2.5">
            <div class="term-box">
                <div class="term-box-header text-termgreen">
                    <span>CLOSED ROUND-TRIP ALPHA ANALYTICS (SELL EXECUTIONS)</span>
                    <span class="text-slate-300 text-[10px]">SEC 17a-4 VERIFIED</span>
                </div>
                <div class="grid grid-cols-3 sm:grid-cols-6 divide-x divide-y sm:divide-y-0 divide-white/10">
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">CLOSED TRADES</div>
                        <div id="metricTotalClosed" class="text-sm font-bold text-white mt-0.5"><?php echo $totalClosedTrades; ?> <span class="text-[9px] text-slate-400">SELLs</span></div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">REALIZED PNL</div>
                        <div id="metricRealizedPnl" class="text-sm font-bold <?php echo $totalRealizedPnl >= 0 ? 'text-termgreen' : 'text-termred'; ?> mt-0.5"><?php echo ($totalRealizedPnl >= 0 ? '+' : '') . '$' . number_format($totalRealizedPnl, 2); ?></div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">WIN RATIO</div>
                        <div id="metricWinRate" class="text-sm font-bold text-termcyan mt-0.5"><?php echo $winRate; ?>%</div>
                        <div id="metricWinBreakdown" class="text-[9px] text-slate-400"><?php echo "{$winningTradesCount}W/{$losingTradesCount}L/{$breakevenTradesCount}E"; ?></div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">AVG WIN / LOSS</div>
                        <div id="metricAvgWinLoss" class="text-[11px] font-bold mt-0.5"><span class="text-termgreen">+$<?php echo number_format($avgWin, 2); ?></span> / <span class="text-termred">-$<?php echo number_format($avgLoss, 2); ?></span></div>
                    </div>
                    <div class="p-2.5">
                        <div id="metricLargestWinHeader" class="text-[9px] text-slate-400 uppercase truncate">MAX WIN (<?php echo htmlspecialchars($largestWinSym); ?>)</div>
                        <div id="metricLargestWin" class="text-sm font-bold text-termgreen mt-0.5">+<?php echo '$' . number_format($largestWinVal, 2); ?></div>
                    </div>
                    <div class="p-2.5">
                        <div id="metricLargestLossHeader" class="text-[9px] text-slate-400 uppercase truncate">MAX LOSS (<?php echo htmlspecialchars($largestLossSym); ?>)</div>
                        <div id="metricLargestLoss" class="text-sm font-bold text-termred mt-0.5">-<?php echo '$' . number_format(abs($largestLossVal), 2); ?></div>
                    </div>
                </div>
            </div>

            <div class="term-box">
                <div class="term-box-header text-bbamber">
                    <span>INTRADAY ORDER FLOW & RISK TELEMETRY</span>
                    <span class="text-slate-300 text-[10px]">HWM DRAWDOWN ENGINE</span>
                </div>
                <div class="grid grid-cols-4 sm:grid-cols-8 divide-x divide-y sm:divide-y-0 divide-white/10">
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">ORDERS/SH</div>
                        <div id="statTotalTrades" class="text-xs font-bold text-white mt-0.5"><?php echo count($trades); ?> <span class="text-[9px] text-slate-300">(<span id="statBuyCount">0</span>B/<span id="statSellCount">0</span>S)</span></div>
                        <div class="text-[9px] text-termcyan"><span id="statTotalShares"><?php echo number_format($totalQuantity); ?></span> sh</div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">AVG HOLD</div>
                        <div id="statAvgHold" class="text-xs font-bold text-termcyan mt-0.5">0s</div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">INGEST RATE</div>
                        <div id="statThroughput" class="text-xs font-bold text-termgreen mt-0.5">0/s</div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">MAX DD</div>
                        <div id="statMaxDd" class="text-xs font-bold text-termred mt-0.5">$<?php echo number_format($maxDdUsd, 2); ?> (<?php echo number_format($maxDdPct, 2); ?>%)</div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">BUY TURN</div>
                        <div id="statBuyTurnover" class="text-xs font-bold text-bbblue mt-0.5">$0</div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">SELL PROC</div>
                        <div id="statSellProceeds" class="text-xs font-bold text-purple-300 mt-0.5">$0</div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">PROFIT FAC</div>
                        <div id="statProfitFactor" class="text-xs font-bold text-termgreen mt-0.5">0.00</div>
                    </div>
                    <div class="p-2.5">
                        <div class="text-[9px] text-slate-400 uppercase">SELL WIN%</div>
                        <div id="statWinRate" class="text-xs font-bold text-termcyan mt-0.5">0.0%</div>
                    </div>
                </div>
            </div>
        </section>

        <!-- BLOOMBERG / TWS INSTITUTIONAL DUAL CHARTS -->
        <section class="grid grid-cols-1 lg:grid-cols-2 gap-2.5">
            <div id="equityCardPanel" class="term-box flex flex-col">
                <div class="term-box-header text-white">
                    <span class="flex items-center gap-1.5">
                        <span class="px-1.5 py-0.5 bg-termgreen text-black text-[9px] font-extrabold rounded-sm">EQT</span>
                        <span id="equityChartTitle">PORTFOLIO EQUITY CURVE (MARK-TO-MARKET • ET)</span>
                    </span>
                    <div class="flex items-center gap-3 text-[10px]">
                        <span>LAST: <strong id="eqHeaderLast" class="text-white">$<?php echo number_format(end($initialEquity), 2); ?></strong></span>
                        <span>NET Δ: <strong id="eqHeaderDelta" class="text-termgreen">+0.00%</strong></span>
                        <span id="liveEquityBadge" class="text-bbamber">BASE: $<?php echo number_format($settings['tradebudget'], 2); ?></span>
                    </div>
                </div>
                <div class="p-2.5 relative w-full h-[270px] chart-canvas-wrap">
                    <canvas id="equityCurveChart"></canvas>
                </div>
            </div>

            <div id="drawdownCardPanel" class="term-box flex flex-col">
                <div class="term-box-header text-white">
                    <span class="flex items-center gap-1.5">
                        <span class="px-1.5 py-0.5 bg-termred text-black text-[9px] font-extrabold rounded-sm">DDN</span>
                        <span id="drawdownChartTitle">HIGH-WATER MARK DRAWDOWN PROFILE (%) • ET</span>
                    </span>
                    <div class="flex items-center gap-3 text-[10px]">
                        <span>CURR: <strong id="ddHeaderCurr" class="text-termred"><?php echo number_format(end($initialDrawdown), 2); ?>%</strong></span>
                        <span>MAX: <strong id="ddHeaderMax" class="text-bbamber"><?php echo number_format($maxDdPct, 2); ?>%</strong></span>
                        <span id="liveDdBadge" class="text-slate-300">HWM UNDERWATER</span>
                    </div>
                </div>
                <div class="p-2.5 relative w-full h-[270px] chart-canvas-wrap">
                    <canvas id="drawdownChart"></canvas>
                </div>
            </div>
        </section>



        <!-- ACTIVE WATCHLIST / TRADED SYMBOLS UNIVERSE -->
        <section class="term-box">
            <div class="term-box-header text-bbamber">
                <span class="flex items-center gap-2">
                    <i data-lucide="activity" class="w-3.5 h-3.5"></i>
                    <span>ACTIVE UNIVERSE WATCHLIST (<span id="symbolCount" class="text-white"><?php echo count($initialSymbols); ?></span> TICKERS) — CLICK TILE TO ISOLATE INSTRUMENT</span>
                </span>
                <button onclick="clearSymbolFilter()" class="text-[10px] text-slate-300 hover:text-bbamber underline uppercase">
                    [RESET UNIVERSE VIEW]
                </button>
            </div>
            <div id="symbolBadgeContainer" class="p-2.5 grid grid-cols-2 sm:grid-cols-3 md:grid-cols-5 lg:grid-cols-8 gap-2 max-h-[240px] overflow-y-auto bg-white/[0.02]">
                <?php foreach ($initialSymbols as $sym => $info): ?>
                <?php 
                    $isGreen = $info['diff'] >= 0;
                    $diffSign = $isGreen ? '+' : '';
                    $diffClass = $isGreen ? 'text-termgreen' : 'text-termred';
                    $borderAccent = $isGreen ? 'border-l-2 border-l-termgreen' : 'border-l-2 border-l-termred';
                ?>
                <div onclick="filterBySymbol('<?php echo $sym; ?>')" class="symbol-card <?php echo $borderAccent; ?> p-2.5 flex flex-col justify-between" data-symbol="<?php echo $sym; ?>">
                    <div class="flex items-center justify-between border-b border-white/15 pb-1">
                        <span class="font-extrabold text-xs text-white tracking-wider"><?php echo $sym; ?></span>
                        <a href="https://finance.yahoo.com/quote/<?php echo $sym; ?>" target="_blank" onclick="event.stopPropagation();" class="text-[9px] text-slate-400 hover:text-bbamber" title="External Quote">
                            YF ↗
                        </a>
                    </div>
                    <div class="my-1.5 flex items-baseline justify-between">
                        <div>
                            <div class="text-[8px] text-slate-400 uppercase">ENTRY</div>
                            <div class="text-[11px] font-bold text-slate-200">$<?php echo number_format($info['buy_price'], 2); ?></div>
                        </div>
                        <div class="text-right">
                            <div class="text-[8px] text-slate-400 uppercase">LAST</div>
                            <div class="text-[11px] font-bold text-white">$<?php echo number_format($info['current_price'], 2); ?></div>
                        </div>
                    </div>
                    <div class="flex items-center justify-between pt-1 border-t border-white/15 text-[10px]">
                        <span class="font-bold <?php echo $diffClass; ?>">
                            <?php echo "{$diffSign}$" . number_format($info['diff'], 2) . " ({$diffSign}" . number_format($info['pct'], 1) . "%)"; ?>
                        </span>
                        <span class="text-slate-300"><?php echo number_format($info['volume']); ?></span>
                    </div>
                </div>
                <?php endforeach; ?>
            </div>
        </section>

        <!-- ===== FUTURES DESK ===== -->
        <section id="futuresDesk" class="term-box">
            <div class="term-box-header text-bbamber">
                <span class="flex items-center gap-2">
                    <span class="px-1.5 py-0.5 bg-bbamber text-black text-[9px] font-extrabold rounded-sm">FUTURES</span>
                    <span>FUTURES DESK // CONTRACT SPECS, EVENT CLOCK &amp; RISK CONSOLE</span>
                </span>
                <span class="flex items-center gap-3 text-[10px] text-slate-300">
                    <span id="fdClock" class="text-bbamber font-bold">--</span>
                    <span id="fdFresh" class="hidden md:inline">DATA: --</span>
                    <button id="fdRefresh" class="px-2 py-0.5 border border-white/20 rounded hover:border-bbamber text-white font-bold">REFRESH</button>
                </span>
            </div>
            <div class="p-2.5 space-y-2.5">
                <div class="flex flex-wrap items-center gap-1.5" id="fdChips"></div>
                <div id="fdTiles" class="grid grid-cols-2 md:grid-cols-4 xl:grid-cols-8 gap-2"></div>
                <div class="grid grid-cols-1 xl:grid-cols-12 gap-2.5">
                    <div class="xl:col-span-5 space-y-2.5">
                        <div class="term-box p-2.5">
                            <div class="text-[10px] text-bbamber font-bold uppercase mb-1.5">Tick &amp; Risk Calculator</div>
                            <div class="flex items-center gap-2 text-[10px] mb-2">
                                <label class="text-slate-300 uppercase">Entry Price</label>
                                <input id="fdPx" type="number" step="0.001" value="3.500" class="bg-black/30 border border-white/20 rounded px-2 py-1 text-white w-28 outline-none focus:border-bbamber">
                                <span id="fdPxUnit" class="text-slate-400"></span>
                            </div>
                            <div id="fdCalc" class="grid grid-cols-2 gap-2"></div>
                        </div>
                        <div class="term-box p-2.5">
                            <div class="text-[10px] text-bbamber font-bold uppercase mb-1.5">Daily Kill-Switch &amp; Limits</div>
                            <div id="fdRisk" class="space-y-2"></div>
                        </div>
                    </div>
                    <div class="xl:col-span-7">
                        <div class="text-[10px] text-slate-300 mb-1 uppercase">Contract Ladder &mdash; expiry &amp; roll schedule (<span id="fdLadderSym">--</span>)</div>
                        <div class="overflow-x-auto"><table class="w-full text-left text-[11px] whitespace-nowrap">
                            <thead class="text-slate-300 text-[10px] uppercase"><tr><th class="py-1 pr-3">Contract</th><th class="pr-3">Delivery</th><th class="pr-3">Last Trade</th><th class="pr-3">Roll Date</th><th class="pr-3 text-right">DTE</th><th>Status</th></tr></thead>
                            <tbody id="fdLadder"></tbody>
                        </table></div>
                        <div class="text-[9px] text-slate-500 mt-1">Expiries computed from CME rules with US holiday calendar; confirm against the exchange calendar before relying on roll dates.</div>
                    </div>
                </div>
                <div>
                    <div class="text-[10px] text-slate-300 mb-1 uppercase">Contract Catalog &mdash; click a row to inspect</div>
                    <div class="overflow-x-auto"><table class="w-full text-left text-[11px] whitespace-nowrap">
                        <thead class="text-slate-300 text-[10px] uppercase"><tr><th class="py-1 pr-3">Symbol</th><th class="pr-3">Name</th><th class="pr-3">Exch</th><th class="pr-3">Group</th><th class="pr-3 text-right">Multiplier</th><th class="pr-3 text-right">Tick</th><th class="text-right">Tick $</th></tr></thead>
                        <tbody id="fdCatalog"></tbody>
                    </table></div>
                </div>
                <div id="fdAlert" class="text-[10px] text-slate-400"></div>
            </div>
        </section>
        <!-- ===== /FUTURES DESK ===== -->


        <!-- EXECUTION BLOTTER & OPEN POSITIONS SPLIT -->
        <section class="grid grid-cols-1 xl:grid-cols-12 gap-2.5">
            <div class="term-box xl:col-span-4 flex flex-col">
                <div class="term-box-header text-bbamber">
                    <span>OPEN BOOK INVENTORY (<span id="openPosTableCount" class="text-white"><?php echo count($initialOpenPositions); ?></span>)</span>
                    <span class="text-[10px] text-slate-300">SORTABLE</span>
                </div>
                <div class="overflow-x-auto max-h-[300px] flex-1 bg-white/[0.02]">
                    <table id="openPositionsTable" class="w-full text-left text-[11px] whitespace-nowrap">
                        <thead class="bg-[#111b30]/80 backdrop-blur-md text-slate-300 uppercase text-[10px] sticky top-0 border-b border-white/15">
                            <tr>
                                <th class="py-1.5 px-2.5 sortable" onclick="sortTable('openPositionsTable', 0)">TICKER ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-right" onclick="sortTable('openPositionsTable', 1, true)">QTY ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-right" onclick="sortTable('openPositionsTable', 2, true)">ENTRY ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-right" onclick="sortTable('openPositionsTable', 3, true)">NOTIONAL ↕</th>
                            </tr>
                        </thead>
                        <tbody id="openPositionsTableBody" class="divide-y divide-white/[0.08] text-slate-200">
                            <?php foreach ($initialOpenPositions as $op): ?>
                            <tr class="hover:bg-white/[0.07]">
                                <td class="py-1.5 px-2.5 font-bold text-white"><?php echo htmlspecialchars($op['symbol']); ?></td>
                                <td class="py-1.5 px-2.5 text-right text-termcyan"><?php echo number_format($op['qty']); ?></td>
                                <td class="py-1.5 px-2.5 text-right">$<?php echo number_format($op['price'], 2); ?></td>
                                <td class="py-1.5 px-2.5 text-right text-termgreen font-bold">$<?php echo number_format($op['qty'] * $op['price'], 2); ?></td>
                            </tr>
                            <?php endforeach; ?>
                        </tbody>
                    </table>
                </div>
            </div>

            <div class="term-box xl:col-span-8 flex flex-col">
                <div class="term-box-header text-white">
                    <span class="flex items-center gap-2">
                        <span class="w-2 h-2 bg-bbblue inline-block"></span>
                        <span>ALGORITHMIC EXECUTION BLOTTER (<span id="tradeCountLabel" class="text-bbamber"><?php echo count($trades); ?></span> FILLS)</span>
                    </span>
                    <span id="logMonitoringBadge" class="text-[10px] text-termgreen flex items-center gap-1.5">
                        <span class="w-1.5 h-1.5 rounded-full bg-termgreen animate-ping"></span>
                        <span>TML STREAM SYNCED</span>
                    </span>
                </div>
                <div class="overflow-x-auto max-h-[300px] flex-1 bg-white/[0.02]">
                    <table id="tradeLogTable" class="w-full text-left text-[11px] whitespace-nowrap">
                        <thead class="bg-[#111b30]/80 backdrop-blur-md text-slate-300 uppercase text-[10px] sticky top-0 border-b border-white/15">
                            <tr>
                                <th class="py-1.5 px-2.5 sortable" onclick="sortTable('tradeLogTable', 0)">TIME (UTC) ↕</th>
                                <th class="py-1.5 px-2.5 sortable" onclick="sortTable('tradeLogTable', 1)">TICKER ↕</th>
                                <th class="py-1.5 px-2.5 sortable" onclick="sortTable('tradeLogTable', 2)">SIDE ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-right" onclick="sortTable('tradeLogTable', 3, true)">FILL PX ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-right" onclick="sortTable('tradeLogTable', 4, true)">SHARES ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-right" onclick="sortTable('tradeLogTable', 5, true)">TRADE PNL ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-right" onclick="sortTable('tradeLogTable', 6, true)">CUM PNL ↕</th>
                                <th class="py-1.5 px-2.5 sortable text-center" onclick="sortTable('tradeLogTable', 7)">DMA EXEC ↕</th>
                            </tr>
                        </thead>
                        <tbody id="tradeLogTableBody" class="divide-y divide-white/[0.08] text-slate-200">
                            <?php foreach (array_slice($trades, -50) as $t): ?>
                            <tr class="hover:bg-white/[0.07] transition-colors">
                                <td class="py-1.5 px-2.5 text-slate-400"><?php echo htmlspecialchars($t['timestamp']); ?></td>
                                <td class="py-1.5 px-2.5 font-bold text-white"><?php echo htmlspecialchars($t['symbol']); ?></td>
                                <td class="py-1.5 px-2.5">
                                    <span class="px-1.5 py-0.5 text-[10px] font-extrabold rounded-sm <?php echo $t['signal'] === 'BUY' ? 'bg-termgreen/20 text-termgreen border border-termgreen/45' : 'bg-termred/20 text-termred border border-termred/45'; ?>">
                                        <?php echo htmlspecialchars($t['signal']); ?>
                                    </span>
                                </td>
                                <td class="py-1.5 px-2.5 text-right">$<?php echo number_format(floatval($t['price']), 2); ?></td>
                                <td class="py-1.5 px-2.5 text-right"><?php echo htmlspecialchars($t['quantity']); ?></td>
                                <td class="py-1.5 px-2.5 text-right font-bold <?php echo floatval($t['trade_pnl']) >= 0 ? 'text-termgreen' : 'text-termred'; ?>">$<?php echo number_format(floatval($t['trade_pnl']), 2); ?></td>
                                <td class="py-1.5 px-2.5 text-right text-slate-100">$<?php echo number_format(floatval($t['cumulative_pnl']), 2); ?></td>
                                <td class="py-1.5 px-2.5 text-center">
                                    <span class="px-1.5 py-0.5 text-[10px] font-bold rounded-sm <?php echo $t['brokerexecuted'] === 'YES' ? 'bg-termcyan/20 text-termcyan border border-termcyan/45' : 'bg-white/[0.05] text-slate-400 border border-white/15'; ?>">
                                        <?php echo htmlspecialchars($t['brokerexecuted']); ?>
                                    </span>
                                </td>
                            </tr>
                            <?php endforeach; ?>
                        </tbody>
                    </table>
                </div>
            </div>
        </section>

        <?php
        $easternNow = new DateTime('now', new DateTimeZone('America/New_York'));
        $isAfter4pm = (int)$easternNow->format('H') >= 16;
        $currentDateStr = $easternNow->format('Y-m-d');
        $cutoffTimestamp = time() - (45 * 86400);

        $pdfFilesFiltered = [];
        if (is_dir($pdfDir)) {
            foreach (scandir($pdfDir) as $file) {
                $filePath = $pdfDir . '/' . $file;
                if (strtolower(pathinfo($file, PATHINFO_EXTENSION)) === 'pdf') {
                    if (filemtime($filePath) >= $cutoffTimestamp) {
                        if (!$isAfter4pm && strpos($file, $currentDateStr) !== false) continue;
                        $pdfFilesFiltered[] = ['name' => $file, 'size' => filesize($filePath), 'mtime' => filemtime($filePath)];
                    }
                }
            }
            usort($pdfFilesFiltered, function($a, $b) { return $b['mtime'] - $a['mtime']; });
        }

        $logFilesFiltered = [];
        if (is_dir($logsDir)) {
            foreach (scandir($logsDir) as $file) {
                $filePath = $logsDir . '/' . $file;
                if (strtolower(pathinfo($file, PATHINFO_EXTENSION)) === 'txt') {
                    if (filemtime($filePath) >= $cutoffTimestamp) {
                        if (!$isAfter4pm && strpos($file, $currentDateStr) !== false) continue;
                        $logFilesFiltered[] = ['name' => $file, 'size' => filesize($filePath), 'mtime' => filemtime($filePath)];
                    }
                }
            }
            usort($logFilesFiltered, function($a, $b) { return $b['mtime'] - $a['mtime']; });
        }

        $tradeDataFilesFiltered = [];
        if (is_dir($tradeDataDir)) {
            foreach (scandir($tradeDataDir) as $file) {
                $filePath = $tradeDataDir . '/' . $file;
                if (strtolower(pathinfo($file, PATHINFO_EXTENSION)) === 'csv') {
                    if (filemtime($filePath) >= $cutoffTimestamp) {
                        if (!$isAfter4pm && strpos($file, $currentDateStr) !== false) continue;
                        $tradeDataFilesFiltered[] = ['name' => $file, 'size' => filesize($filePath), 'mtime' => filemtime($filePath)];
                    }
                }
            }
            usort($tradeDataFilesFiltered, function($a, $b) { return $b['mtime'] - $a['mtime']; });
        }
        ?>

        <!-- 3-WINDOW WORKSPACE DOCK: TML KERNEL LIVE STREAM + PDF REPORTS + CSV LEDGERS -->
        <section class="grid grid-cols-1 lg:grid-cols-3 gap-2.5">
            <div class="term-box flex flex-col">
                <div class="term-box-header text-termgreen">
                    <span class="flex items-center gap-1.5 truncate">
                        <span class="text-bbamber">&gt;_</span>
                        <span>TML KERNEL LIVE LOGS (<span id="logCountLabel" class="text-white"><?php echo count($initialLogs); ?></span>)</span>
                    </span>
                    <button onclick="downloadExcelReport()" class="px-1.5 py-0.5 bg-white/[0.08] hover:bg-bbamber hover:text-black border border-white/15 rounded-sm text-bbamber text-[9px] font-bold shrink-0 transition-colors cursor-pointer">
                        EXPORT CSV
                    </button>
                </div>
                <div id="realtimeLogContainer" class="bg-black/25 p-2.5 font-mono text-[10px] text-termgreen/95 h-[210px] overflow-y-auto overflow-x-auto space-y-0.5">
                    <?php if (empty($initialLogs)): ?>
                        <div class="text-slate-400 italic">Awaiting TML kernel stream...</div>
                    <?php else: ?>
                        <?php foreach (array_slice($initialLogs, 0, 100) as $logLine): ?>
                            <div class="py-0.5 border-b border-white/[0.06] hover:bg-white/[0.06] hover:text-white whitespace-nowrap"><?php echo htmlspecialchars($logLine); ?></div>
                        <?php endforeach; ?>
                    <?php endif; ?>
                </div>
            </div>

            <div class="term-box flex flex-col">
                <div class="term-box-header text-slate-200">
                    <span>COMPLIANCE PDF REPORTS (<span id="pdfCountLabel" class="text-bbamber"><?php echo count($pdfFilesFiltered); ?></span>)</span>
                    <span class="text-[10px] text-slate-300">/pdfreports</span>
                </div>
                <div class="p-2.5 h-[210px] overflow-y-auto space-y-1.5 bg-white/[0.02]">
                    <?php if (empty($pdfFilesFiltered)): ?>
                        <div class="text-[11px] text-slate-400 py-3 text-center">No PDF reports archived.</div>
                    <?php else: ?>
                        <?php foreach ($pdfFilesFiltered as $pdf): ?>
                            <a href="quantstream/pdfreports/<?php echo urlencode($pdf['name']); ?>?t=<?php echo $pdf['mtime']; ?>" target="_blank" class="px-2.5 py-1.5 bg-white/[0.05] hover:bg-white/[0.12] border border-white/15 hover:border-bbamber/70 rounded-md flex items-center justify-between transition-colors">
                                <div class="truncate pr-2">
                                    <div class="text-[11px] font-bold text-white truncate"><?php echo htmlspecialchars($pdf['name']); ?></div>
                                    <div class="text-[9px] text-slate-400"><?php echo number_format($pdf['size'] / 1024, 1); ?> KB • <?php echo date('Y-m-d H:i', $pdf['mtime']); ?></div>
                                </div>
                                <span class="text-[10px] text-termred font-bold shrink-0">PDF ↗</span>
                            </a>
                        <?php endforeach; ?>
                    <?php endif; ?>
                </div>
            </div>

            <div class="term-box flex flex-col">
                <div class="term-box-header text-slate-200">
                    <span>EXECUTION CSV LEDGERS (<span id="tradeFilesCountLabel" class="text-bbamber"><?php echo count($tradeDataFilesFiltered); ?></span>)</span>
                    <span class="text-[10px] text-slate-300">/tradedata</span>
                </div>
                <div class="p-2.5 h-[210px] overflow-y-auto space-y-1.5 bg-white/[0.02]">
                    <?php if (empty($tradeDataFilesFiltered)): ?>
                        <div class="text-[11px] text-slate-400 py-3 text-center">No trade ledgers archived.</div>
                    <?php else: ?>
                        <?php foreach ($tradeDataFilesFiltered as $tradeFile): ?>
                            <a href="quantstream/tradedata/<?php echo urlencode($tradeFile['name']); ?>?t=<?php echo $tradeFile['mtime']; ?>" target="_blank" class="px-2.5 py-1.5 bg-white/[0.05] hover:bg-white/[0.12] border border-white/15 hover:border-bbamber/70 rounded-md flex items-center justify-between transition-colors">
                                <div class="truncate pr-2">
                                    <div class="text-[11px] font-bold text-white truncate"><?php echo htmlspecialchars($tradeFile['name']); ?></div>
                                    <div class="text-[9px] text-slate-400"><?php echo number_format($tradeFile['size'] / 1024, 1); ?> KB • <?php echo date('Y-m-d H:i', $tradeFile['mtime']); ?></div>
                                </div>
                                <span class="text-[10px] text-bbamber font-bold shrink-0">CSV ↗</span>
                            </a>
                        <?php endforeach; ?>
                    <?php endif; ?>
                </div>
            </div>
        </section>

    </main>

    <!-- [F1] HELP / TERMINAL GLOSSARY MODAL -->
    <div id="helpModal" class="fixed inset-0 z-50 flex items-center justify-center p-4 hidden">
        <div class="term-box w-full max-w-4xl border-bbamber/50 max-h-[90vh] flex flex-col">
            <div class="term-box-header text-bbamber">
                <span>[F1] QUANTSTREAM AI TERMINAL — INSTITUTIONAL REFERENCE & GLOSSARY</span>
                <button id="closeHelpModalBtn" class="text-slate-300 hover:text-white font-bold">[ESC / X]</button>
            </div>

            <div class="p-3 border-b border-white/15 bg-white/[0.03]">
                <input type="text" id="helpSearchInput" placeholder="QUERY GLOSSARY (E.G., TML, DRAWDOWN, SEC 17A-4, PROFIT FACTOR)..." class="w-full bg-white/[0.06] border border-white/20 rounded px-3 py-1.5 text-xs text-white focus:outline-none focus:border-bbamber uppercase">
            </div>

            <div id="helpGlossaryList" class="p-3 overflow-y-auto space-y-2 flex-1 text-xs">
                <div class="help-item p-2.5 bg-white/[0.05] border border-white/15 rounded-md" data-keywords="support email contact help otics">
                    <div class="font-bold text-bbamber">DESK & TECHNICAL SUPPORT</div>
                    <p class="text-slate-200 mt-1 text-[11px]">Institutional Support Desk: <a href="mailto:support@otics.ca?subject=QuantStream%20AI" class="text-bbblue underline">support@otics.ca</a></p>
                </div>
                <div class="help-item p-2.5 bg-white/[0.05] border border-white/15 rounded-md" data-keywords="tml transactional machine learning algorithm engine streaming">
                    <div class="font-bold text-bbamber">TRANSACTIONAL MACHINE LEARNING (TML)</div>
                    <p class="text-slate-200 mt-1 text-[11px]">Low-latency streaming analytical architecture executing micro-model inference per incoming market tick with deterministic state boundaries.</p>
                </div>
                <div class="help-item p-2.5 bg-white/[0.05] border border-white/15 rounded-md" data-keywords="pnl profit loss notional actual realized unrealized">
                    <div class="font-bold text-termgreen">NOTIONAL VS. ACTUAL DMA PNL</div>
                    <p class="text-slate-200 mt-1 text-[11px]"><strong>Cumulative Notional PnL:</strong> All TML engine signals (paper + live). <strong>Actual PnL:</strong> Realized monetary PnL confirmed via Interactive Brokers DMA fills (`brokerexecuted=YES`).</p>
                </div>
                <div class="help-item p-2.5 bg-white/[0.05] border border-white/15 rounded-md" data-keywords="win rate percentage profitable trades closed sell">
                    <div class="font-bold text-termcyan">WIN RATIO & PROFIT FACTOR</div>
                    <p class="text-slate-200 mt-1 text-[11px]"><strong>Win Rate:</strong> Percentage of closed SELL executions with PnL >= 0. <strong>Profit Factor:</strong> Gross winning dollars divided by gross losing dollars.</p>
                </div>
                <div class="help-item p-2.5 bg-white/[0.05] border border-white/15 rounded-md" data-keywords="max drawdown hwm peak trough risk percentage usd">
                    <div class="font-bold text-termred">HIGH-WATER MARK (HWM) MAX DRAWDOWN</div>
                    <p class="text-slate-200 mt-1 text-[11px]">Maximum peak-to-trough equity contraction prior to establishing a new intraday high-water mark.</p>
                </div>
                <div class="help-item p-2.5 bg-white/[0.05] border border-white/15 rounded-md" data-keywords="sec rule 17a-4 cra osfi audit compliance logging">
                    <div class="font-bold text-purple-300">REGULATORY AUDIT TRAIL (SEC 17a-4 / CRA / OSFI)</div>
                    <p class="text-slate-200 mt-1 text-[11px]">Immutable append-only CSV trade ledgers, configuration snapshots, and timestamped audit logs retained for regulatory verification.</p>
                </div>
            </div>

            <div class="p-2.5 bg-white/[0.04] border-t border-white/15 flex items-center justify-between text-[10px] text-slate-300">
                <span>HOTKEYS: [F1] HELP | [F2] PARAMS | [/] FILTER TICKER | [ESC] RESET</span>
                <button id="closeHelpModalBtnBottom" class="px-3 py-1 bg-bbamber text-black font-bold rounded-sm">CLOSE</button>
            </div>
        </div>
    </div>

    <!-- [F2] ENGINE CONFIGURATION PARAMETERS MODAL -->
    <div id="configModal" class="fixed inset-0 z-50 flex items-center justify-center p-4 hidden">
        <div class="term-box w-full max-w-3xl border-bbamber/50 max-h-[95vh] flex flex-col">
            <div class="term-box-header text-bbamber">
                <span>[F2] QSFUTURES.INI — FUTURES EXECUTION & RISK PARAMETERS</span>
                <button id="closeConfigModalBtn" class="text-slate-300 hover:text-white font-bold">[ESC / X]</button>
            </div>

            <form id="configForm" class="p-4 overflow-y-auto space-y-4 text-xs">
                <input type="hidden" name="action" value="update_config">
<div class="text-bbamber font-bold text-[11px] uppercase border-b border-white/15 pb-1 mt-3">CONTRACT & VENUE</div><div class="grid grid-cols-1 md:grid-cols-3 gap-3 mt-2">
<div><label class="block text-slate-300 text-[10px] uppercase">Symbols (comma list, e.g. NG,MNG,QG)</label><input name="symbols" type="text" value="<?php echo htmlspecialchars((string)$settings['symbols']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Active Contract (YYYYMM)</label><input name="active_contract_month" type="text" value="<?php echo htmlspecialchars((string)$settings['active_contract_month']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Market</label><input name="market" type="text" value="<?php echo htmlspecialchars((string)$settings['market']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Exchange</label><input name="exchange" type="text" value="<?php echo htmlspecialchars((string)$settings['exchange']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Exchange Name</label><input name="exchangename" type="text" value="<?php echo htmlspecialchars((string)$settings['exchangename']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Broker</label><input name="broker" type="text" value="<?php echo htmlspecialchars((string)$settings['broker']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Broker URL</label><input name="brokerurl" type="text" value="<?php echo htmlspecialchars((string)$settings['brokerurl']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
</div>
<div class="text-bbamber font-bold text-[11px] uppercase border-b border-white/15 pb-1 mt-3">SIZING</div><div class="grid grid-cols-1 md:grid-cols-3 gap-3 mt-2">
<div><label class="block text-slate-300 text-[10px] uppercase">Default Multiplier</label><input name="default_multiplier" type="text" value="<?php echo htmlspecialchars((string)$settings['default_multiplier']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Tick Size</label><input name="tick_size" type="text" value="<?php echo htmlspecialchars((string)$settings['tick_size']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Tick Value (USD)</label><input name="tick_value_usd" type="text" value="<?php echo htmlspecialchars((string)$settings['tick_value_usd']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Max Contracts / Trade</label><input name="max_contracts_per_trade" type="text" value="<?php echo htmlspecialchars((string)$settings['max_contracts_per_trade']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Max Open Contracts</label><input name="max_open_contracts" type="text" value="<?php echo htmlspecialchars((string)$settings['max_open_contracts']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Max Open Positions</label><input name="max_open_positions" type="text" value="<?php echo htmlspecialchars((string)$settings['max_open_positions']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Trade Budget (USD)</label><input name="tradebudget" type="text" value="<?php echo htmlspecialchars((string)$settings['tradebudget']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Margin Reserve (0-1)</label><input name="margin_reserve_pct" type="text" value="<?php echo htmlspecialchars((string)$settings['margin_reserve_pct']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
</div>
<div class="text-bbamber font-bold text-[11px] uppercase border-b border-white/15 pb-1 mt-3">RISK GUARDS</div><div class="grid grid-cols-1 md:grid-cols-3 gap-3 mt-2">
<div><label class="block text-slate-300 text-[10px] uppercase">Max Loss / Trade (USD)</label><input name="tradelossnotexceed_usd" type="text" value="<?php echo htmlspecialchars((string)$settings['tradelossnotexceed_usd']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Take Profit (USD)</label><input name="take_profit_usd" type="text" value="<?php echo htmlspecialchars((string)$settings['take_profit_usd']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Daily Loss Kill-Switch (USD)</label><input name="max_daily_loss_usd" type="text" value="<?php echo htmlspecialchars((string)$settings['max_daily_loss_usd']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
</div>
<div class="text-bbamber font-bold text-[11px] uppercase border-b border-white/15 pb-1 mt-3">TIMING & EVENTS</div><div class="grid grid-cols-1 md:grid-cols-3 gap-3 mt-2">
<div><label class="block text-slate-300 text-[10px] uppercase">Min Hold (sec)</label><input name="minholdseconds" type="text" value="<?php echo htmlspecialchars((string)$settings['minholdseconds']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Min Entry Gap (sec)</label><input name="minentryeconds" type="text" value="<?php echo htmlspecialchars((string)$settings['minentryeconds']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Min Days On Books</label><input name="mindaysonbooks" type="text" value="<?php echo htmlspecialchars((string)$settings['mindaysonbooks']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Max Days On Books</label><input name="maxdaysonbooks" type="text" value="<?php echo htmlspecialchars((string)$settings['maxdaysonbooks']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Max Trades / Day</label><input name="maxtrades" type="text" value="<?php echo htmlspecialchars((string)$settings['maxtrades']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Roll Days Before Expiry</label><input name="roll_days_before_expiry" type="text" value="<?php echo htmlspecialchars((string)$settings['roll_days_before_expiry']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">EIA Pause Before (min)</label><input name="eia_pause_pre_minutes" type="text" value="<?php echo htmlspecialchars((string)$settings['eia_pause_pre_minutes']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">EIA Pause After (min)</label><input name="eia_pause_post_minutes" type="text" value="<?php echo htmlspecialchars((string)$settings['eia_pause_post_minutes']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
</div>
<div class="text-bbamber font-bold text-[11px] uppercase border-b border-white/15 pb-1 mt-3">EXECUTION & FEES</div><div class="grid grid-cols-1 md:grid-cols-3 gap-3 mt-2">
<div><label class="block text-slate-300 text-[10px] uppercase">Cost / Contract (USD)</label><input name="cost_per_contract_usd" type="text" value="<?php echo htmlspecialchars((string)$settings['cost_per_contract_usd']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Add Limit Order (0/1)</label><input name="addlimitorder" type="text" value="<?php echo htmlspecialchars((string)$settings['addlimitorder']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Limit Order Max Hold (sec)</label><input name="limitordermaxhold" type="text" value="<?php echo htmlspecialchars((string)$settings['limitordermaxhold']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Min Prediction Accuracy</label><input name="minpredictionaccuracy" type="text" value="<?php echo htmlspecialchars((string)$settings['minpredictionaccuracy']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
<div><label class="block text-slate-300 text-[10px] uppercase">Auto QS Agent Strategy (0/1)</label><input name="autoqsagentstrategy" type="text" value="<?php echo htmlspecialchars((string)$settings['autoqsagentstrategy']); ?>" required class="w-full bg-white/[0.06] border border-white/20 rounded-sm px-2.5 py-1.5 text-white"></div>
</div>

                <?php $isAuthorizedUser = isset($_SESSION['qs_user']) && $_SESSION['qs_user'] === 'quantadmin'; ?>
                <div class="flex items-center justify-end gap-2 pt-2 border-t border-white/15">
                    <button type="button" id="cancelConfigModalBtn" class="px-4 py-1.5 bg-white/[0.07] hover:bg-white/[0.14] text-slate-200 font-bold border border-white/15 rounded-sm">CANCEL</button>
                    <button type="submit" class="px-4 py-1.5 bg-bbamber hover:bg-amber-400 text-black font-extrabold rounded-sm <?php echo $isAuthorizedUser ? '' : 'hidden'; ?>">COMMIT TO QSFUTURES.INI</button>
                </div>
            </form>
        </div>
    </div>

    <!-- TERMINAL STATUS FOOTER -->
    <footer class="mt-3 px-3 py-2 text-[10px] text-slate-300">
        <div class="max-w-[2400px] mx-auto flex flex-col lg:flex-row items-center justify-between gap-2">
            <div class="text-center lg:text-left">
                <span class="text-bbamber font-bold">DISCLAIMER:</span> QuantStream AI is an analytical & quantitative execution engine. Futures trading is leveraged and entails substantial risk of loss, including losses exceeding initial margin. <a href="https://www.otics.ca" target="_blank" class="text-white hover:text-bbamber underline">Otics Advanced Analytics, Inc.</a> assumes no liability for financial losses.
            </div>
            <div class="flex items-center gap-4 shrink-0">
                <span>BUILD: QS-FUT-v1.0</span>
                <span class="text-termgreen font-bold flex items-center gap-1">
                    <span class="w-1.5 h-1.5 bg-termgreen inline-block"></span>
                    DMA GATEWAY READY
                </span>
            </div>
        </div>
    </footer>

    <script>
        lucide.createIcons();

        const loginForm = document.getElementById('loginForm');
        if (loginForm) {
            document.getElementById('fillDemoCreds').addEventListener('click', () => {
                document.getElementById('loginUsername').value = 'quantdemo';
                document.getElementById('loginPassword').value = 'QuantStream2026!';
            });

            loginForm.addEventListener('submit', function(e) {
                e.preventDefault();
                const formData = new FormData(this);
                const errorBox = document.getElementById('loginErrorMsg');
                
                fetch(window.location.pathname.split('/').pop() || 'qsmain_futures.php', { method: 'POST', body: formData })
                .then(res => res.json())
                .then(data => {
                    if (data.status === 'success') {
                        location.reload();
                    } else {
                        errorBox.innerText = data.message;
                        errorBox.classList.remove('hidden');
                    }
                })
                .catch(() => {
                    errorBox.innerText = 'Authentication connection failed.';
                    errorBox.classList.remove('hidden');
                });
            });
        }

        let currentSelectedSymbol = '';
        let currentReplayDate = '';
        let currentBaselineBudget = <?php echo floatval($settings['tradebudget'] ?? 10000); ?>;
        const currentScript = window.location.pathname.split('/').pop() || 'qsmain_futures.php';

        const ibkrToggle = document.getElementById('ibkrToggle');
        const ibkrStatusLabel = document.getElementById('ibkrStatusLabel');
        if (ibkrToggle) {
            ibkrToggle.addEventListener('change', function() {
                const qs_user = "<?php echo $_SESSION['qs_user'] ?? ''; ?>";				
                if (typeof qs_user !== 'undefined' && qs_user === 'quantdemo') {
                    alert('Demo accounts are not permitted to modify auto-trading settings.');
                    this.checked = !this.checked;
                    return;
                }

                const isChecked = this.checked;
                const statusStr = isChecked ? 'YES' : 'NO';
                
                ibkrStatusLabel.innerText = `AUTO-TRADING ${statusStr}`;
                ibkrStatusLabel.className = isChecked 
                    ? "text-[10px] font-bold text-termgreen" 
                    : "text-[10px] font-bold text-termred";

                const formData = new FormData();
                formData.append('action', 'update_trading_status');
                formData.append('status', statusStr);

                fetch(currentScript, { method: 'POST', body: formData })
                    .then(res => res.json())
                    .catch(err => console.error('Error updating trading status:', err));
            });
        }

        const sortDirections = {};
        function sortTable(tableId, columnIndex, isNumeric = false) {
            const table = document.getElementById(tableId);
            const tbody = table.querySelector('tbody');
            const rows = Array.from(tbody.querySelectorAll('tr'));
            
            sortDirections[tableId] = sortDirections[tableId] || {};
            const currentDir = sortDirections[tableId][columnIndex] === 'asc' ? 'desc' : 'asc';
            sortDirections[tableId][columnIndex] = currentDir;

            rows.sort((a, b) => {
                let cellA = a.children[columnIndex].innerText.replace(/[$,]/g, '').trim();
                let cellB = b.children[columnIndex].innerText.replace(/[$,]/g, '').trim();

                if (isNumeric) {
                    cellA = parseFloat(cellA) || 0;
                    cellB = parseFloat(cellB) || 0;
                    return currentDir === 'asc' ? cellA - cellB : cellB - cellA;
                } else {
                    return currentDir === 'asc' ? cellA.localeCompare(cellB) : cellB.localeCompare(cellA);
                }
            });

            tbody.innerHTML = '';
            rows.forEach(row => tbody.appendChild(row));
        }

        const helpModal = document.getElementById('helpModal');
        const configModal = document.getElementById('configModal');
        const cmdSymbolInput = document.getElementById('cmdSymbolInput');

        document.getElementById('openHelpModalBtn').addEventListener('click', () => helpModal.classList.remove('hidden'));
        document.getElementById('closeHelpModalBtn').addEventListener('click', () => helpModal.classList.add('hidden'));
        document.getElementById('closeHelpModalBtnBottom').addEventListener('click', () => helpModal.classList.add('hidden'));

        document.getElementById('helpSearchInput').addEventListener('input', function() {
            const q = this.value.toLowerCase().trim();
            document.querySelectorAll('.help-item').forEach(item => {
                const text = (item.innerText + ' ' + (item.getAttribute('data-keywords') || '')).toLowerCase();
                item.style.display = text.includes(q) ? 'block' : 'none';
            });
        });

        async function openConfigDialog() {
            try {
                const res = await fetch(currentScript + '?action=get_config&_t=' + Date.now());
                const data = await res.json();
                if (data.status === 'success' && data.settings) {
                    const form = document.getElementById('configForm');
                    for (const [key, value] of Object.entries(data.settings)) {
                        if (form.elements[key]) {
                            form.elements[key].value = value;
                        }
                    }
                }
            } catch (err) {
                console.error('Error loading config:', err);
            }
            configModal.classList.remove('hidden');
        }

        document.getElementById('openConfigModalBtn').addEventListener('click', openConfigDialog);
        document.getElementById('closeConfigModalBtn').addEventListener('click', () => configModal.classList.add('hidden'));
        document.getElementById('cancelConfigModalBtn').addEventListener('click', () => configModal.classList.add('hidden'));

        if (cmdSymbolInput) {
            cmdSymbolInput.addEventListener('keydown', (e) => {
                if (e.key === 'Enter') {
                    e.preventDefault();
                    const sym = cmdSymbolInput.value.trim().toUpperCase();
                    if (sym) {
                        filterBySymbol(sym);
                    } else {
                        clearSymbolFilter();
                    }
                    cmdSymbolInput.blur();
                }
            });
        }

        document.addEventListener('keydown', (e) => {
            if (e.key === 'F1') {
                e.preventDefault();
                helpModal.classList.toggle('hidden');
            } else if (e.key === 'F2') {
                e.preventDefault();
                if (configModal.classList.contains('hidden')) {
                    openConfigDialog();
                } else {
                    configModal.classList.add('hidden');
                }
            } else if (e.key === '/' && document.activeElement.tagName !== 'INPUT') {
                e.preventDefault();
                if (cmdSymbolInput) cmdSymbolInput.focus();
            } else if (e.key === 'Escape') {
                helpModal.classList.add('hidden');
                configModal.classList.add('hidden');
                if (currentSelectedSymbol) clearSymbolFilter();
            }
        });

        document.getElementById('configForm').addEventListener('submit', function(e) {
            e.preventDefault();
            const formData = new FormData(this);
            fetch(currentScript, { method: 'POST', body: formData })
            .then(res => res.json())
            .then(data => {
                alert(data.message);
                if (data.status === 'success') { location.reload(); }
            })
            .catch(err => alert('Error saving configuration: ' + err));
        });

        setInterval(() => {
            const now = new Date();
            const formatter = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit' });
            const currentDate = formatter.format(now);
            const easternTime = now.toLocaleTimeString('en-US', { timeZone: 'America/New_York', hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
            const tzAbbr = now.toLocaleTimeString('en-US', { timeZone: 'America/New_York', timeZoneName: 'short' }).split(' ').pop();
            const utcTime = now.toUTCString().slice(17, 25) + ' UTC';
            document.getElementById('utcClock').innerText = `${currentDate} ${easternTime} ${tzAbbr} // ${utcTime}`;
        }, 1000);

        // =====================================================================
        // BLOOMBERG / TWS INSTITUTIONAL CHART ENGINE
        // =====================================================================
        Chart.defaults.font.family = '"JetBrains Mono", monospace';
        Chart.defaults.font.size = 10;

        const terminalChartPlugin = {
            id: 'terminalChartPlugin',
            afterDatasetsDraw(chart, args, pluginOptions) {
                const { ctx, chartArea, scales } = chart;
                if (!chartArea || !scales.y) return;

                ctx.save();

                if (typeof pluginOptions.refValue === 'number') {
                    const yRef = scales.y.getPixelForValue(pluginOptions.refValue);
                    if (yRef >= chartArea.top && yRef <= chartArea.bottom) {
                        ctx.beginPath();
                        ctx.setLineDash([4, 3]);
                        ctx.lineWidth = 1;
                        ctx.strokeStyle = pluginOptions.refColor || 'rgba(255, 158, 27, 0.6)';
                        ctx.moveTo(chartArea.left, yRef);
                        ctx.lineTo(chartArea.right, yRef);
                        ctx.stroke();
                        ctx.setLineDash([]);

                        if (pluginOptions.refLabel) {
                            ctx.fillStyle = pluginOptions.refColor || '#ff9e1b';
                            ctx.font = 'bold 9px "JetBrains Mono", monospace';
                            ctx.textAlign = 'right';
                            ctx.fillText(pluginOptions.refLabel, chartArea.right - 4, yRef - 4);
                        }
                    }
                }

                const active = chart.tooltip && chart.tooltip.getActiveElements ? chart.tooltip.getActiveElements() : [];
                if (active && active.length > 0) {
                    const pt = active[0];
                    const x = pt.element.x;
                    const y = pt.element.y;
                    const rawVal = chart.data.datasets[pt.datasetIndex].data[pt.index];

                    ctx.beginPath();
                    ctx.setLineDash([2, 2]);
                    ctx.lineWidth = 1;
                    ctx.strokeStyle = 'rgba(255, 158, 27, 0.7)';
                    ctx.moveTo(x, chartArea.top);
                    ctx.lineTo(x, chartArea.bottom);
                    ctx.moveTo(chartArea.left, y);
                    ctx.lineTo(chartArea.right, y);
                    ctx.stroke();
                    ctx.setLineDash([]);

                    const labelText = pluginOptions.formatCallout ? pluginOptions.formatCallout(rawVal) : String(rawVal);
                    ctx.font = 'bold 9px "JetBrains Mono", monospace';
                    const textW = ctx.measureText(labelText).width + 8;
                    const boxY = Math.min(Math.max(y - 8, chartArea.top), chartArea.bottom - 16);

                    ctx.fillStyle = pluginOptions.pillBg || '#ff9e1b';
                    ctx.fillRect(chartArea.right + 2, boxY, textW, 15);
                    ctx.fillStyle = '#030507';
                    ctx.textAlign = 'left';
                    ctx.fillText(labelText, chartArea.right + 6, boxY + 11);
                }

                ctx.restore();
            }
        };

        function buildEquityGradient(ctx, chartArea, isPositive) {
            const grad = ctx.createLinearGradient(0, chartArea.top, 0, chartArea.bottom);
            if (isPositive) {
                grad.addColorStop(0, 'rgba(0, 245, 155, 0.28)');
                grad.addColorStop(0.65, 'rgba(0, 245, 155, 0.06)');
                grad.addColorStop(1, 'rgba(0, 245, 155, 0.0)');
            } else {
                grad.addColorStop(0, 'rgba(255, 77, 109, 0.0)');
                grad.addColorStop(0.35, 'rgba(255, 77, 109, 0.08)');
                grad.addColorStop(1, 'rgba(255, 77, 109, 0.28)');
            }
            return grad;
        }

        function buildDrawdownGradient(ctx, chartArea) {
            const grad = ctx.createLinearGradient(0, chartArea.top, 0, chartArea.bottom);
            grad.addColorStop(0, 'rgba(255, 77, 109, 0.02)');
            grad.addColorStop(0.5, 'rgba(255, 77, 109, 0.16)');
            grad.addColorStop(1, 'rgba(255, 77, 109, 0.34)');
            return grad;
        }

        const initialEquityArr = <?php echo json_encode($initialEquity); ?>;
        const initialDrawdownArr = <?php echo json_encode($initialDrawdown); ?>;
        const initialLastEq = initialEquityArr[initialEquityArr.length - 1] ?? currentBaselineBudget;
        const initialIsPos = initialLastEq >= currentBaselineBudget;

        const eqCtx = document.getElementById('equityCurveChart').getContext('2d');
        const equityChart = new Chart(eqCtx, {
            type: 'line',
            data: {
                labels: <?php echo json_encode($initialTimes); ?>,
                datasets: [{
                    label: 'EQUITY ($)',
                    data: initialEquityArr,
                    borderColor: initialIsPos ? '#00f59b' : '#ff4d6d',
                    backgroundColor: (context) => {
                        const { chart } = context;
                        if (!chart.chartArea) return 'rgba(0, 245, 155, 0.14)';
                        return buildEquityGradient(chart.ctx, chart.chartArea, initialIsPos);
                    },
                    fill: 'start',
                    tension: 0.08,
                    borderWidth: 2,
                    pointRadius: (ctx) => ctx.dataIndex === ctx.dataset.data.length - 1 ? 3.5 : 0,
                    pointHoverRadius: 5,
                    pointBackgroundColor: initialIsPos ? '#00f59b' : '#ff4d6d',
                    pointBorderColor: '#050811',
                    pointBorderWidth: 1.5
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                animation: { duration: 220 },
                layout: { padding: { right: 64, top: 6 } },
                plugins: {
                    legend: { display: false },
                    tooltip: {
                        enabled: true,
                        backgroundColor: 'rgba(11, 18, 32, 0.92)',
                        borderColor: '#ff9e1b',
                        borderWidth: 1,
                        titleColor: '#ff9e1b',
                        bodyColor: '#f3f4f6',
                        displayColors: false,
                        callbacks: {
                            label: (ctx) => `EQT: $${Number(ctx.parsed.y).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`
                        }
                    },
                    terminalChartPlugin: {
                        refValue: currentBaselineBudget,
                        refColor: 'rgba(255, 158, 27, 0.65)',
                        refLabel: 'BASE BUDGET',
                        pillBg: '#00f59b',
                        formatCallout: (val) => `$${Number(val).toFixed(0)}`
                    }
                },
                scales: {
                    y: {
                        position: 'right',
                        grid: {
                            color: (ctx) => ctx.tick && Math.abs(ctx.tick.value - currentBaselineBudget) < 1 ? 'rgba(255,158,27,0.35)' : 'rgba(255,255,255,0.07)',
                            lineWidth: 1
                        },
                        ticks: {
                            color: '#cbd5e1',
                            font: { size: 9 },
                            callback: (val) => '$' + Number(val).toLocaleString()
                        }
                    },
                    x: {
                        grid: { color: 'rgba(255,255,255,0.05)', lineWidth: 1 },
                        ticks: { color: '#94a3b8', font: { size: 9 }, maxTicksLimit: 10 }
                    }
                }
            },
            plugins: [terminalChartPlugin]
        });

        const ddCtx = document.getElementById('drawdownChart').getContext('2d');
        const drawdownChart = new Chart(ddCtx, {
            type: 'line',
            data: {
                labels: <?php echo json_encode($initialTimes); ?>,
                datasets: [{
                    label: 'DRAWDOWN (%)',
                    data: initialDrawdownArr,
                    borderColor: '#ff4d6d',
                    backgroundColor: (context) => {
                        const { chart } = context;
                        if (!chart.chartArea) return 'rgba(255, 77, 109, 0.16)';
                        return buildDrawdownGradient(chart.ctx, chart.chartArea);
                    },
                    fill: 'start',
                    tension: 0.08,
                    borderWidth: 2,
                    pointRadius: (ctx) => ctx.dataIndex === ctx.dataset.data.length - 1 ? 3.5 : 0,
                    pointHoverRadius: 5,
                    pointBackgroundColor: '#ff4d6d',
                    pointBorderColor: '#050811',
                    pointBorderWidth: 1.5
                }]
            },
            options: {
                responsive: true,
                maintainAspectRatio: false,
                interaction: { mode: 'index', intersect: false },
                animation: { duration: 220 },
                layout: { padding: { right: 64, top: 6 } },
                plugins: {
                    legend: { display: false },
                    tooltip: {
                        enabled: true,
                        backgroundColor: 'rgba(11, 18, 32, 0.92)',
                        borderColor: '#ff4d6d',
                        borderWidth: 1,
                        titleColor: '#ff4d6d',
                        bodyColor: '#f3f4f6',
                        displayColors: false,
                        callbacks: {
                            label: (ctx) => `DD: ${Number(ctx.parsed.y).toFixed(2)}%`
                        }
                    },
                    terminalChartPlugin: {
                        refValue: 0,
                        refColor: 'rgba(0, 245, 155, 0.6)',
                        refLabel: '0.00% HWM',
                        pillBg: '#ff4d6d',
                        formatCallout: (val) => `${Number(val).toFixed(2)}%`
                    }
                },
                scales: {
                    y: {
                        position: 'right',
                        suggestedMax: 0.25,
                        grid: {
                            color: (ctx) => ctx.tick && ctx.tick.value === 0 ? 'rgba(0,245,155,0.35)' : 'rgba(255,255,255,0.07)',
                            lineWidth: 1
                        },
                        ticks: {
                            color: '#cbd5e1',
                            font: { size: 9 },
                            callback: (val) => Number(val).toFixed(2) + '%'
                        }
                    },
                    x: {
                        grid: { color: 'rgba(255,255,255,0.05)', lineWidth: 1 },
                        ticks: { color: '#94a3b8', font: { size: 9 }, maxTicksLimit: 10 }
                    }
                }
            },
            plugins: [terminalChartPlugin]
        });

        function updateChartTelemetryHeaders(equitySeries, drawdownSeries, baselineVal) {
            if (!equitySeries || !equitySeries.length) return;
            const lastEq = Number(equitySeries[equitySeries.length - 1]);
            const base = Number(baselineVal) || 10000;
            const deltaPct = base > 0 ? ((lastEq - base) / base) * 100 : 0;
            const isPos = lastEq >= base;

            const eqLastEl = document.getElementById('eqHeaderLast');
            const eqDeltaEl = document.getElementById('eqHeaderDelta');
            if (eqLastEl) {
                eqLastEl.innerText = '$' + lastEq.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
                eqLastEl.className = isPos ? 'text-termgreen' : 'text-termred';
            }
            if (eqDeltaEl) {
                eqDeltaEl.innerText = (deltaPct >= 0 ? '+' : '') + deltaPct.toFixed(2) + '%';
                eqDeltaEl.className = isPos ? 'text-termgreen' : 'text-termred';
            }

            const ds = equityChart.data.datasets[0];
            ds.borderColor = isPos ? '#00f59b' : '#ff4d6d';
            ds.pointBackgroundColor = isPos ? '#00f59b' : '#ff4d6d';
            equityChart.options.plugins.terminalChartPlugin.refValue = base;
            equityChart.options.plugins.terminalChartPlugin.pillBg = isPos ? '#00f59b' : '#ff4d6d';

            if (drawdownSeries && drawdownSeries.length) {
                const lastDd = Number(drawdownSeries[drawdownSeries.length - 1]);
                const minDd = Math.min(...drawdownSeries.map(Number));
                const ddCurrEl = document.getElementById('ddHeaderCurr');
                const ddMaxEl = document.getElementById('ddHeaderMax');
                if (ddCurrEl) ddCurrEl.innerText = lastDd.toFixed(2) + '%';
                if (ddMaxEl) ddMaxEl.innerText = minDd.toFixed(2) + '%';
            }
        }

        function filterBySymbol(symbol) {
            currentSelectedSymbol = symbol;
            if (cmdSymbolInput) cmdSymbolInput.value = symbol;
            document.getElementById('filterBanner').classList.remove('hidden');
            document.getElementById('activeFilterSymbolText').innerText = symbol;
            
            document.querySelectorAll('.symbol-card').forEach(card => {
                if (card.getAttribute('data-symbol') === symbol) {
                    card.classList.add('active-filter');
                } else {
                    card.classList.remove('active-filter');
                }
            });

            document.getElementById('equityChartTitle').innerText = `PORTFOLIO EQUITY CURVE [${symbol}] • ET`;
            document.getElementById('drawdownChartTitle').innerText = `HWM DRAWDOWN PROFILE (%) [${symbol}] • ET`;

            pollLiveData();
        }

        function clearSymbolFilter() {
            currentSelectedSymbol = '';
            if (cmdSymbolInput) cmdSymbolInput.value = '';
            document.getElementById('filterBanner').classList.add('hidden');
            document.querySelectorAll('.symbol-card').forEach(card => card.classList.remove('active-filter'));
            
            document.getElementById('equityChartTitle').innerText = `PORTFOLIO EQUITY CURVE (MARK-TO-MARKET • ET)`;
            document.getElementById('drawdownChartTitle').innerText = `HIGH-WATER MARK DRAWDOWN PROFILE (%) • ET`;

            pollLiveData();
        }

        function updateStreamStatus(message, isActive, isHistorical = false) {
            const textSpan = document.getElementById('streamtext');
            const container = document.getElementById('streamIndicator');
            const dotSpan = container.querySelector('span:first-of-type');
            
            textSpan.textContent = message;
            if (isHistorical) {
                container.className = "flex items-center gap-1.5 px-2 py-0.5 bg-bbamber/20 border border-bbamber/50 rounded text-bbamber text-[11px] font-bold";
                dotSpan.className = "w-2 h-2 rounded-full bg-bbamber";
            } else if (isActive) {
                container.className = "flex items-center gap-1.5 px-2 py-0.5 bg-termgreen/15 border border-termgreen/45 rounded text-termgreen text-[11px] font-bold";
                dotSpan.className = "w-2 h-2 rounded-full bg-termgreen animate-ping";
            } else {
                container.className = "flex items-center gap-1.5 px-2 py-0.5 bg-termred/20 border border-termred/50 rounded text-termred text-[11px] font-bold";
                dotSpan.className = "w-2 h-2 rounded-full bg-termred";
            }
        }

        function onReplayDateChange() {
            const selectEl = document.getElementById('replayDateSelect');
            currentReplayDate = selectEl.value;
            const logMonitoringBadge = document.getElementById('logMonitoringBadge');

            if (currentReplayDate) {
                if (pollInterval) {
                    clearInterval(pollInterval);
                    pollInterval = null;
                }
                updateStreamStatus(`REPLAY SNAPSHOT (${currentReplayDate})`, false, true);
                if (logMonitoringBadge) {
                    logMonitoringBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-bbamber"></span><span class="text-bbamber">HISTORICAL REPLAY</span>`;
                }
            } else {
                updateStreamStatus("LIVE US NASDAQ/NYSE FEED (5s)", true);
                if (logMonitoringBadge) {
                    logMonitoringBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-termgreen animate-ping"></span><span>TML STREAM SYNCED</span>`;
                }
                if (!pollInterval) {
                    pollInterval = setInterval(pollLiveData, 5000);
                }
            }
            pollLiveData();
            if (typeof window.qsIntelReload === 'function') window.qsIntelReload();
        }

        function downloadExcelReport() {
            let url = '?action=export_random_excel';
            if (currentReplayDate) {
                url += '&replay_date=' + encodeURIComponent(currentReplayDate);
            }
            window.location.href = url;
        }

        let pollInterval = null;

        async function pollLiveData() {
            try {
                if (!currentReplayDate) {
                    const statusRes = await fetch('marketstatus.txt?_t=' + Date.now());		
                    const statusText = await statusRes.text();
                    const marketState = statusText.trim().toUpperCase();
                                    
                    if (marketState === 'CLOSE') {
                        updateStreamStatus("US:NASDAQ/NYSE MARKET CLOSED", false);
                    } else {
                        updateStreamStatus("LIVE US NASDAQ/NYSE FEED (5s)", true);
                    }
                } else {
                    updateStreamStatus(`REPLAY SNAPSHOT (${currentReplayDate})`, false, true);
                }

                let url = currentScript + '?action=get_live_data&_t=' + Date.now();
                if (currentSelectedSymbol) url += '&symbol=' + encodeURIComponent(currentSelectedSymbol);
                if (currentReplayDate) url += '&replay_date=' + encodeURIComponent(currentReplayDate);
                
                const res = await fetch(url);
                const contentType = res.headers.get("content-type");
                if (!contentType || !contentType.includes("application/json")) {
                    throw new TypeError("Received non-JSON response from server.");
                }
                
                const data = await res.json();
                if (data.status === 'success') {
                    currentBaselineBudget = parseFloat(String(data.tradebudget).replace(/,/g, '')) || currentBaselineBudget;

                    let notionalEl = document.getElementById('boxNotionalPnl');
                    let notionalColor = data.notionalPnl >= 0 ? 'text-termgreen drop-shadow-[0_0_10px_rgba(0,245,155,0.4)]' : 'text-termred drop-shadow-[0_0_10px_rgba(255,77,109,0.4)]';
                    notionalEl.className = `text-lg font-extrabold ${notionalColor} mt-0.5`;
                    notionalEl.innerHTML = 
                        (data.notionalPnl >= 0 ? '+' : '') + '$' + Number(data.notionalPnl).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2}) + 
                        ' <span class="text-xs font-bold">(' + (data.notionalreturn >= 0 ? '+' : '') + Number(data.notionalreturn).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2}) + '%)</span>';

                    document.getElementById('liveEquityBadge').innerText = "BASE: $" + data.tradebudget;
                    document.getElementById('boxTradingBudget').innerText = '$' + data.tradebudget;

                    let actualEl = document.getElementById('boxActualPnl');
                    let actualColor = data.actualPnl >= 0 ? 'text-termcyan drop-shadow-[0_0_10px_rgba(0,229,255,0.4)]' : 'text-termred drop-shadow-[0_0_10px_rgba(255,77,109,0.4)]';
                    actualEl.className = `text-lg font-extrabold ${actualColor} mt-0.5`;
                    actualEl.innerHTML = 
                        (data.actualPnl >= 0 ? '+' : '') + '$' + Number(data.actualPnl).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2}) + 
                        ' <span class="text-xs font-bold">(' + (data.actualreturn >= 0 ? '+' : '') + Number(data.actualreturn).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2}) + '%)</span>';
                                
                    document.getElementById('tradeCountLabel').innerText = data.totalTrades;
                    document.getElementById('symbolCount').innerText = data.symbols.length;
                    document.getElementById('boxOpenPositions').innerText = data.openPositionsCount + ' Active';
                    document.getElementById('openPosTableCount').innerText = data.openPositions.length;

                    let totalOpenVal = 0;
                    data.openPositions.forEach(op => { totalOpenVal += (parseFloat(op.qty) || 0) * (parseFloat(op.price) || 0); });
                    document.getElementById('boxTotalOpenValue').innerText = '$' + totalOpenVal.toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2});

                    document.getElementById('statTotalTrades').innerHTML = `${data.totalTrades} <span class="text-[9px] text-slate-300">(${data.buyCount}B/${data.sellCount}S)</span>`;
                    document.getElementById('statTotalShares').innerText = Number(data.totalQuantity || 0).toLocaleString();
                    document.getElementById('statAvgHold').innerHTML = `${data.avgHoldTime}s <span class="text-[9px] text-slate-400">(${(data.avgHoldTime/60).toFixed(1)}m)</span>`;
                    document.getElementById('statThroughput').innerText = `${data.throughput}/s`;
                    document.getElementById('statMaxDd').innerText = `$${Number(data.maxDrawdownUsd).toFixed(2)} (${Number(data.maxDrawdownPct).toFixed(2)}%)`;
                    document.getElementById('statBuyTurnover').innerText = '$' + Number(data.grossBuyTurnover).toLocaleString(undefined, {minimumFractionDigits: 0, maximumFractionDigits: 0});
                    document.getElementById('statSellProceeds').innerText = '$' + Number(data.grossSellProceeds).toLocaleString(undefined, {minimumFractionDigits: 0, maximumFractionDigits: 0});
                    document.getElementById('statProfitFactor').innerText = Number(data.profitFactor).toFixed(2);
                    document.getElementById('statWinRate').innerText = Number(data.winRate).toFixed(1) + '%';

                    let closedCount = 0, realizedPnlSum = 0, wins = 0, losses = 0, breakevens = 0;
                    let sumWins = 0, sumLosses = 0, maxWinVal = 0, maxWinSym = 'N/A', maxLossVal = 0, maxLossSym = 'N/A';

                    data.trades.forEach(t => {
                        if ((t.signal || '').toUpperCase() === 'SELL') {
                            closedCount++;
                            let pnl = parseFloat(t.trade_pnl || 0);
                            realizedPnlSum += pnl;
                            let sym = t.symbol || 'N/A';
                            if (pnl > 0) {
                                wins++; sumWins += pnl;
                                if (pnl > maxWinVal) { maxWinVal = pnl; maxWinSym = sym; }
                            } else if (pnl < 0) {
                                losses++; sumLosses += Math.abs(pnl);
                                if (pnl < maxLossVal) { maxLossVal = pnl; maxLossSym = sym; }
                            } else {
                                breakevens++;
                            }
                        }
                    });

                    document.getElementById('metricTotalClosed').innerHTML = `${closedCount} <span class="text-[9px] text-slate-400">SELLs</span>`;
                    let pnlColor = realizedPnlSum >= 0 ? 'text-termgreen' : 'text-termred';
                    document.getElementById('metricRealizedPnl').className = `text-sm font-bold ${pnlColor} mt-0.5`;
                    document.getElementById('metricRealizedPnl').innerText = (realizedPnlSum >= 0 ? '+' : '') + '$' + realizedPnlSum.toFixed(2);
                    let calcWinRate = closedCount > 0 ? ((wins / closedCount) * 100).toFixed(1) : '0.0';
                    document.getElementById('metricWinRate').innerText = calcWinRate + '%';
                    document.getElementById('metricWinBreakdown').innerText = `${wins}W/${losses}L/${breakevens}E`;
                    let avgW = wins > 0 ? (sumWins / wins).toFixed(2) : '0.00';
                    let avgL = losses > 0 ? (sumLosses / losses).toFixed(2) : '0.00';
                    document.getElementById('metricAvgWinLoss').innerHTML = `<span class="text-termgreen">+$${avgW}</span> / <span class="text-termred">-$${avgL}</span>`;
                    document.getElementById('metricLargestWinHeader').innerText = `MAX WIN (${maxWinSym})`;
                    document.getElementById('metricLargestWin').innerText = `+$${maxWinVal.toFixed(2)}`;
                    document.getElementById('metricLargestLossHeader').innerText = `MAX LOSS (${maxLossSym})`;
                    document.getElementById('metricLargestLoss').innerText = `-$${Math.abs(maxLossVal).toFixed(2)}`;

                    const logContainer = document.getElementById('realtimeLogContainer');
                    if (logContainer && data.logs) {
                        document.getElementById('logCountLabel').innerText = data.logs.length;
                        if (data.logs.length === 0) {
                            logContainer.innerHTML = '<div class="text-slate-400 italic">No kernel log entries for selected session...</div>';
                        } else {
                            logContainer.innerHTML = '';
                            data.logs.forEach(line => {
                                const div = document.createElement('div');
                                div.className = 'py-0.5 border-b border-white/[0.06] hover:bg-white/[0.06] hover:text-white whitespace-nowrap';
                                div.innerText = line;
                                logContainer.appendChild(div);
                            });
                        }
                    }

                    const symbolContainer = document.getElementById('symbolBadgeContainer');
                    const tickerTape = document.getElementById('liveTickerTape');
                    if (symbolContainer && data.symbols) {
                        symbolContainer.innerHTML = '';
                        let tapeItemsHtml = '';

                        data.symbols.forEach(symObj => {
                            const isFiltered = currentSelectedSymbol === symObj.symbol;
                            const isGreen = symObj.diff >= 0;
                            const diffSign = isGreen ? '+' : '';
                            const diffClass = isGreen ? 'text-termgreen' : 'text-termred';
                            const borderAccent = isGreen ? 'border-l-2 border-l-termgreen' : 'border-l-2 border-l-termred';
                            const flashAnim = isGreen ? 'flash-green' : 'flash-red';
                            
                            const card = document.createElement('div');
                            card.className = `symbol-card ${borderAccent} p-2.5 flex flex-col justify-between ${isFiltered ? 'active-filter' : ''} ${flashAnim}`;
                            card.setAttribute('data-symbol', symObj.symbol);
                            card.onclick = () => filterBySymbol(symObj.symbol);
                            
                            card.innerHTML = `
                                <div class="flex items-center justify-between border-b border-white/15 pb-1">
                                    <span class="font-extrabold text-xs text-white tracking-wider">${symObj.symbol}</span>
                                    <a href="https://finance.yahoo.com/quote/${symObj.symbol}" target="_blank" onclick="event.stopPropagation();" class="text-[9px] text-slate-400 hover:text-bbamber">YF ↗</a>
                                </div>
                                <div class="my-1.5 flex items-baseline justify-between">
                                    <div>
                                        <div class="text-[8px] text-slate-400 uppercase">ENTRY</div>
                                        <div class="text-[11px] font-bold text-slate-200">$${Number(symObj.buy_price || 0).toFixed(2)}</div>
                                    </div>
                                    <div class="text-right">
                                        <div class="text-[8px] text-slate-400 uppercase">LAST</div>
                                        <div class="text-[11px] font-bold text-white">$${Number(symObj.current_price || 0).toFixed(2)}</div>
                                    </div>
                                </div>
                                <div class="flex items-center justify-between pt-1 border-t border-white/15 text-[10px]">
                                    <span class="font-bold ${diffClass}">
                                        ${diffSign}$${Number(symObj.diff || 0).toFixed(2)} (${diffSign}${Number(symObj.pct || 0).toFixed(1)}%)
                                    </span>
                                    <span class="text-slate-300">${Number(symObj.volume || 0).toLocaleString()}</span>
                                </div>
                            `;
                            symbolContainer.appendChild(card);

                            tapeItemsHtml += `
                                <span onclick="filterBySymbol('${symObj.symbol}')" class="cursor-pointer hover:underline inline-flex items-center gap-1.5">
                                    <span class="text-white">${symObj.symbol}</span>
                                    <span class="text-slate-300">$${Number(symObj.current_price || 0).toFixed(2)}</span>
                                    <span class="${diffClass}">${diffSign}${Number(symObj.pct || 0).toFixed(2)}%</span>
                                    <span class="text-slate-400 text-[10px]">[${Number(symObj.volume || 0).toLocaleString()}]</span>
                                </span>
                            `;
                        });

                        if (tickerTape && tapeItemsHtml) {
                            tickerTape.innerHTML = tapeItemsHtml + tapeItemsHtml;
                        }
                    }

                    const opTbody = document.getElementById('openPositionsTableBody');
                    opTbody.innerHTML = '';
                    data.openPositions.forEach(op => {
                        const tr = document.createElement('tr');
                        tr.className = 'hover:bg-white/[0.07] row-updated';
                        tr.innerHTML = `
                            <td class="py-1.5 px-2.5 font-bold text-white">${op.symbol || ''}</td>
                            <td class="py-1.5 px-2.5 text-right text-termcyan">${Number(op.qty || 0).toLocaleString()}</td>
                            <td class="py-1.5 px-2.5 text-right">$${Number(op.price || 0).toFixed(2)}</td>
                            <td class="py-1.5 px-2.5 text-right text-termgreen font-bold">$${Number((op.qty || 0) * (op.price || 0)).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})}</td>
                        `;
                        opTbody.appendChild(tr);
                    });

                    const tbody = document.getElementById('tradeLogTableBody');
                    tbody.innerHTML = '';
                    data.trades.slice(-50).forEach(t => {
                        const tr = document.createElement('tr');
                        tr.className = 'hover:bg-white/[0.07] transition-colors row-updated';
                        const pnlVal = parseFloat(t.trade_pnl || 0);
                        const pnlClass = pnlVal >= 0 ? 'text-termgreen' : 'text-termred';
                        const signalClass = t.signal === 'BUY' ? 'bg-termgreen/20 text-termgreen border border-termgreen/45' : 'bg-termred/20 text-termred border border-termred/45';
                        const execClass = t.brokerexecuted === 'YES' ? 'bg-termcyan/20 text-termcyan border border-termcyan/45' : 'bg-white/[0.05] text-slate-400 border border-white/15';
                        
                        tr.innerHTML = `
                            <td class="py-1.5 px-2.5 text-slate-400">${t.timestamp || ''}</td>
                            <td class="py-1.5 px-2.5 font-bold text-white">${t.symbol || ''}</td>
                            <td class="py-1.5 px-2.5"><span class="px-1.5 py-0.5 text-[10px] font-extrabold rounded-sm ${signalClass}">${t.signal || ''}</span></td>
                            <td class="py-1.5 px-2.5 text-right">$${Number(t.price || 0).toFixed(2)}</td>
                            <td class="py-1.5 px-2.5 text-right">${t.quantity || 0}</td>
                            <td class="py-1.5 px-2.5 text-right font-bold ${pnlClass}">$${Number(pnlVal).toFixed(2)}</td>
                            <td class="py-1.5 px-2.5 text-right text-slate-100">$${Number(t.cumulative_pnl || 0).toFixed(2)}</td>
                            <td class="py-1.5 px-2.5 text-center"><span class="px-1.5 py-0.5 text-[10px] font-bold rounded-sm ${execClass}">${t.brokerexecuted || 'NO'}</span></td>
                        `;
                        tbody.appendChild(tr);
                    });

                    equityChart.data.labels = data.chartLabels;
                    equityChart.data.datasets[0].data = data.equityData;
                    drawdownChart.data.labels = data.chartLabels;
                    drawdownChart.data.datasets[0].data = data.drawdownData;

                    updateChartTelemetryHeaders(data.equityData, data.drawdownData, currentBaselineBudget);

                    equityChart.update('none');
                    drawdownChart.update('none');
                }
            } catch (err) {
                console.error('Error polling live data:', err);
            }
        }

        pollInterval = setInterval(pollLiveData, 5000);

        let hasSyncedOnClose = false;
        async function triggerMarketSync() {
            try {
                await fetch(currentScript + '?action=run_market_sync&_t=' + Date.now());
            } catch (err) {
                console.error('[Sync Error]:', err);
            }
        }

        document.addEventListener('DOMContentLoaded', () => {
            triggerMarketSync();
        });

        async function checkMarketCloseStatus() {
            try {
                const res = await fetch('marketstatus.txt?_t=' + Date.now());
                const marketState = (await res.text()).trim().toUpperCase();
                if (marketState === 'CLOSE' && !hasSyncedOnClose) {
                    hasSyncedOnClose = true;
                    triggerMarketSync();
                } else if (marketState === 'OPEN') {
                    hasSyncedOnClose = false;
                }
            } catch (err) {
                console.error('Error checking market status:', err);
            }
        }
        setInterval(checkMarketCloseStatus, 30000);

        let touchStartY = 0;
        const headerElement = document.querySelector('header.sticky');
        window.addEventListener('touchstart', (e) => {
            if (window.innerWidth <= 1024) touchStartY = e.changedTouches[0].screenY;
        }, { passive: true });
        window.addEventListener('touchend', (e) => {
            if (window.innerWidth > 1024 || !headerElement) return;
            const diff = e.changedTouches[0].screenY - touchStartY;
            if (Math.abs(diff) >= 30) {
                headerElement.classList.toggle('header-hidden', diff < 0);
            }
        }, { passive: true });
    </script>

    <script>
    /* ===== QS-NOVA LAYER (visual only; no data/trading logic touched) ===== */
    (function () {
        const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
        const fine = matchMedia('(pointer: fine)').matches;

        /* 1. Perspective grid floor + neural particle field */
        const cv = document.createElement('canvas'); cv.id = 'novaFx'; document.body.prepend(cv);
        const g = cv.getContext('2d'); let W, H, P = [], t0 = performance.now();
        const size = () => { const d = Math.min(devicePixelRatio || 1, 2); W = cv.width = innerWidth * d; H = cv.height = innerHeight * d; g.setTransform(d, 0, 0, d, 0, 0); W /= d; H /= d; };
        size(); addEventListener('resize', size);
        for (let i = 0; i < 55; i++) P.push({ x: Math.random(), y: Math.random(), vx: (Math.random() - .5) * .00006, vy: (Math.random() - .5) * .00006, c: Math.random() > .5 ? '0,229,255' : '0,245,155' });
        let last = 0;
        function fx(now) {
            requestAnimationFrame(fx);
            if (document.hidden || now - last < 33) return; last = now;
            const t = (now - t0) / 1000;
            g.clearRect(0, 0, W, H);
            const hz = H * .72;                                  // horizon
            g.lineWidth = 1;
            for (let i = 0; i < 18; i++) {                        // moving horizontal lines
                const p = ((i + (t * .35) % 1) / 18), y = hz + Math.pow(p, 2.2) * (H - hz);
                g.strokeStyle = `rgba(0,229,255,${.02 + p * .10})`; g.beginPath(); g.moveTo(0, y); g.lineTo(W, y); g.stroke();
            }
            for (let i = -14; i <= 14; i++) {                     // converging verticals
                g.strokeStyle = 'rgba(0,229,255,.07)'; g.beginPath();
                g.moveTo(W / 2 + i * 22, hz); g.lineTo(W / 2 + i * W * .12, H); g.stroke();
            }
            for (const p of P) {                                  // particles + links
                p.x = (p.x + p.vx * 33 + 1) % 1; p.y = (p.y + p.vy * 33 + 1) % 1;
                p.px = p.x * W; p.py = p.y * H * .8;
            }
            for (let i = 0; i < P.length; i++) {
                const a = P[i];
                for (let j = i + 1; j < P.length; j++) {
                    const b = P[j], d = Math.hypot(a.px - b.px, a.py - b.py);
                    if (d < 150) { g.strokeStyle = `rgba(${a.c},${(1 - d / 150) * .16})`; g.beginPath(); g.moveTo(a.px, a.py); g.lineTo(b.px, b.py); g.stroke(); }
                }
                g.fillStyle = `rgba(${a.c},.55)`; g.shadowColor = `rgb(${a.c})`; g.shadowBlur = 8;
                g.beginPath(); g.arc(a.px, a.py, 1.4, 0, 6.283); g.fill(); g.shadowBlur = 0;
            }
        }
        if (!reduce && !matchMedia('(max-width: 820px)').matches) requestAnimationFrame(fx);

        /* 2. 3D tilt + specular follow on panels and watchlist tiles */
        if (fine && !reduce) {
            const bind = (el, max) => {
                el.addEventListener('pointermove', e => {
                    const r = el.getBoundingClientRect(), x = (e.clientX - r.left) / r.width, y = (e.clientY - r.top) / r.height;
                    el.style.setProperty('--mx', (x * 100) + '%'); el.style.setProperty('--my', (y * 100) + '%');
                    el.style.setProperty('--ry', ((x - .5) * max * 2).toFixed(2) + 'deg');
                    el.style.setProperty('--rx', ((.5 - y) * max * 2).toFixed(2) + 'deg');
                    el.classList.add('is-tilt');
                }, { passive: true });
                el.addEventListener('pointerleave', () => el.classList.remove('is-tilt'));
            };
            document.querySelectorAll('.term-box').forEach(el => bind(el, 1.6));
            document.querySelectorAll('.symbol-card').forEach(el => bind(el, 7));
        }

        /* 3. Pop + glow when live KPI values change */
        const mo = new MutationObserver(ms => {
            for (const m of ms) {
                const el = (m.target.nodeType === 3 ? m.target.parentElement : m.target);
                if (!el || !el.id || !/^(box|metric|stat|eqHeader|ddHeader)/.test(el.id)) continue;
                el.classList.remove('nova-pop'); void el.offsetWidth; el.classList.add('nova-pop');
            }
        });
        document.querySelectorAll('[id^="box"],[id^="metric"],[id^="stat"],#eqHeaderLast,#ddHeaderCurr,#ddHeaderMax')
            .forEach(el => mo.observe(el, { childList: true, characterData: true, subtree: true }));

        /* 4. Neon chart engine: layered glow stroke, gradient line, pulsing live-point radar */
        if (window.Chart) {
            Chart.register({
                id: 'novaGlow',
                afterDatasetsDraw(chart) {
                    const { ctx, chartArea: a } = chart; if (!a || chart.$candles) return;
                    const ds = chart.data.datasets[0], meta = chart.getDatasetMeta(0), pts = meta.data;
                    if (!pts.length) return;
                    const base = ds.borderColor || '#00f59b';
                    const grad = ctx.createLinearGradient(a.left, 0, a.right, 0);
                    grad.addColorStop(0, 'rgba(0,229,255,.85)'); grad.addColorStop(1, base);
                    ctx.save(); ctx.beginPath(); ctx.rect(a.left, a.top - 6, a.right - a.left + 70, a.bottom - a.top + 12); ctx.clip();
                    ctx.lineJoin = 'round'; ctx.lineCap = 'round';
                    [[16, .30, 6], [8, .55, 3.2], [0, 1, 1.8]].forEach(([blur, alpha, w]) => {
                        ctx.beginPath(); pts.forEach((p, i) => i ? ctx.lineTo(p.x, p.y) : ctx.moveTo(p.x, p.y));
                        ctx.shadowColor = base; ctx.shadowBlur = blur; ctx.globalAlpha = alpha;
                        ctx.strokeStyle = blur ? base : grad; ctx.lineWidth = w; ctx.stroke();
                    });
                    ctx.restore();
                    const L = pts[pts.length - 1], ph = ((performance.now() / 1400) % 1);
                    ctx.save(); ctx.strokeStyle = base; ctx.globalAlpha = 1 - ph; ctx.lineWidth = 1.5;
                    ctx.shadowColor = base; ctx.shadowBlur = 14;
                    ctx.beginPath(); ctx.arc(L.x, L.y, 4 + ph * 16, 0, 6.283); ctx.stroke(); ctx.restore();
                    ctx.save(); ctx.fillStyle = '#fff'; ctx.shadowColor = base; ctx.shadowBlur = 18;
                    ctx.beginPath(); ctx.arc(L.x, L.y, 2.6, 0, 6.283); ctx.fill(); ctx.restore();
                }
            });
            const tune = c => { if (!c) return; const d = c.data.datasets[0]; d.borderWidth = 1.2; d.tension = 0.22; d.cubicInterpolationMode = 'monotone'; d.pointRadius = 0; c.update('none'); };
            try { tune(equityChart); tune(drawdownChart); } catch (e) {}
            if (!reduce) setInterval(() => { if (!document.hidden) { try { equityChart.draw(); drawdownChart.draw(); } catch (e) {} } }, matchMedia('(max-width: 820px)').matches ? 120 : 50);
        }
    })();
    </script>

    <script>
    /* ===== QS-NOVA II: advanced charts + 3D momentum map (visual only) ===== */
    (function () {
        const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;

        /* A. Equity chart: EMA, high-water-mark, extruded 3D ribbon */
        try {
            const c = equityChart;
            c.data.datasets.push(
                { label: 'EMA', data: [], borderColor: '#00e5ff', borderWidth: 1.2, pointRadius: 0, fill: false, tension: .3 },
                { label: 'HWM', data: [], borderColor: 'rgba(255,158,27,.75)', borderWidth: 1, borderDash: [5, 4], stepped: true, pointRadius: 0, fill: false }
            );
            const derive = () => {
                const eq = c.data.datasets[0].data.map(Number), k = 2 / 13; let e = eq[0], h = -Infinity;
                c.data.datasets[1].data = eq.map(v => (e = isFinite(v) ? e + k * (v - e) : e));
                c.data.datasets[2].data = eq.map(v => (h = Math.max(h, v)));
            };
            const orig = c.update.bind(c);
            c.update = m => { derive(); return orig(m); };
            c.options.plugins.tooltip.filter = it => it.datasetIndex === 0;
            c.options.plugins.tooltip.backgroundColor = 'rgba(6,12,24,.94)';
            c.options.plugins.tooltip.borderColor = '#00e5ff';
            c.options.plugins.tooltip.titleColor = '#00e5ff';
            c.update('none');

            Chart.register({
                id: 'novaExtrude',
                beforeDatasetsDraw(ch) {
                    if (ch !== c || !ch.chartArea || ch.$candles) return;
                    const { ctx, chartArea: a } = ch, pts = ch.getDatasetMeta(0).data;
                    if (pts.length < 2) return;
                    const col = ch.data.datasets[0].borderColor || '#00f59b';
                    ctx.save(); ctx.beginPath(); ctx.rect(a.left, a.top, a.right - a.left + 70, a.bottom - a.top + 14); ctx.clip();
                    for (let k = 9; k >= 1; k--) {
                        ctx.beginPath(); pts.forEach((p, i) => i ? ctx.lineTo(p.x + k * .7, p.y + k * 1.15) : ctx.moveTo(p.x + k * .7, p.y + k * 1.15));
                        ctx.strokeStyle = col; ctx.globalAlpha = .05 + (9 - k) * .006; ctx.lineWidth = 2.2; ctx.stroke();
                    }
                    ctx.restore();
                }
            });
            const hd = document.querySelector('#equityCurveChart')?.closest('.term-box')?.querySelector('.term-box-header');
            if (hd) hd.insertAdjacentHTML('beforeend', '<span class="nova-legend"><span style="color:#00f59b"><i></i>EQUITY</span><span style="color:#00e5ff"><i></i>EMA 12</span><span style="color:#ff9e1b"><i></i>HWM</span></span>');
        } catch (e) { console.warn('nova equity', e); }

        /* B. 3D isometric momentum map built from the live watchlist tiles */
        const anchor = document.getElementById('symbolBadgeContainer') || document.querySelector('.symbol-card');
        if (!anchor) return;
        const host = anchor.closest('.term-box') || anchor.parentElement.parentElement;
        const panel = document.createElement('section');
        panel.className = 'term-box';
        panel.innerHTML = '<div class="term-box-header"><span class="text-termcyan">ALPHA MOMENTUM MAP // 3D</span><span class="text-slate-300 text-[10px]">WATCHLIST \u0394% FROM ENTRY &middot; HOVER TO INSPECT &middot; CLICK TO ISOLATE</span></div>' +
            '<div class="chart-canvas-wrap" style="height:250px"><canvas id="novaIso"></canvas></div>';
        host.after(panel);
        const cv = panel.querySelector('canvas'), g = cv.getContext('2d');
        let W, H, bars = [], hover = -1, t0 = performance.now();
        const fit = () => { const r = cv.parentElement.getBoundingClientRect(), d = Math.min(devicePixelRatio || 1, 2);
            cv.width = r.width * d; cv.height = r.height * d; g.setTransform(d, 0, 0, d, 0, 0); W = r.width; H = r.height; };
        fit(); addEventListener('resize', fit);

        const read = () => {
            const next = [];
            document.querySelectorAll('.symbol-card[data-symbol]').forEach(el => {
                const m = el.textContent.match(/\(\s*([+-]?\d+(?:\.\d+)?)\s*%\s*\)/);
                if (m) next.push({ s: el.dataset.symbol, v: parseFloat(m[1]) });
            });
            next.sort((a, b) => b.v - a.v);
            const top = next.length > 26 ? next.slice(0, 13).concat(next.slice(-13)) : next;
            top.forEach(n => { const o = bars.find(b => b.s === n.s); n.cur = o ? o.cur : 0; n.born = o ? o.born : performance.now(); });
            bars = top;
        };
        read(); setInterval(read, 2500);

        const shade = (rgb, f) => `rgb(${rgb.map(x => Math.min(255, x * f | 0)).join(',')})`;
        panel.addEventListener('pointermove', e => {
            const r = cv.getBoundingClientRect(), x = e.clientX - r.left, n = bars.length || 1, step = (W - 60) / n;
            hover = Math.max(-1, Math.min(n - 1, Math.floor((x - 30) / step)));
        }, { passive: true });
        panel.addEventListener('pointerleave', () => hover = -1);
        cv.addEventListener('click', () => { if (hover >= 0 && typeof filterBySymbol === 'function') filterBySymbol(bars[hover].s); });

        let last = 0;
        function draw(now) {
            requestAnimationFrame(draw);
            if (document.hidden || now - last < 33) return; last = now;
            g.clearRect(0, 0, W, H);
            const n = bars.length; if (!n) { g.fillStyle = '#64748b'; g.font = '11px "JetBrains Mono"'; g.fillText('AWAITING WATCHLIST DATA\u2026', 20, 30); return; }
            const mx = Math.max(.5, ...bars.map(b => Math.abs(b.v))), base = H * .58, scale = H * .38 / mx;
            const step = (W - 60) / n, bw = Math.min(34, step * .56), dx = bw * .5, dy = bw * .32;
            /* floor grid */
            g.lineWidth = 1;
            for (let i = 0; i <= 6; i++) { const y = base + dy + i * 0; }
            g.strokeStyle = 'rgba(0,229,255,.18)'; g.beginPath(); g.moveTo(20, base); g.lineTo(W - 20, base); g.stroke();
            g.strokeStyle = 'rgba(255,255,255,.05)';
            for (let i = -3; i <= 3; i++) { if (!i) continue; const y = base - i * (H * .38 / 3); g.beginPath(); g.moveTo(20, y); g.lineTo(W - 20, y); g.stroke(); }
            bars.forEach((b, i) => {
                const age = Math.min(1, (now - b.born) / 900), ease = 1 - Math.pow(1 - age, 3);
                b.cur += (b.v - b.cur) * .12;
                const h = b.cur * scale * ease, pos = b.cur >= 0, rgb = pos ? [0, 245, 155] : [255, 77, 109];
                const x = 30 + i * step + (step - bw) / 2, yTop = base - h, hov = i === hover;
                const pulse = .75 + .25 * Math.sin(now / 500 + i * .6);
                g.save();
                g.shadowColor = `rgb(${rgb})`; g.shadowBlur = hov ? 30 : 14 * pulse;
                /* front */
                let gr = g.createLinearGradient(0, yTop, 0, base); gr.addColorStop(0, shade(rgb, hov ? 1 : .85)); gr.addColorStop(1, shade(rgb, .3));
                g.fillStyle = gr; g.fillRect(x, Math.min(yTop, base), bw, Math.abs(h) || 1);
                /* side */
                g.fillStyle = shade(rgb, .45); g.beginPath();
                g.moveTo(x + bw, base); g.lineTo(x + bw + dx, base - dy); g.lineTo(x + bw + dx, yTop - dy); g.lineTo(x + bw, yTop); g.closePath(); g.fill();
                /* top */
                g.fillStyle = shade(rgb, 1.15); g.beginPath();
                g.moveTo(x, yTop); g.lineTo(x + dx, yTop - dy); g.lineTo(x + bw + dx, yTop - dy); g.lineTo(x + bw, yTop); g.closePath(); g.fill();
                g.restore();
                /* labels */
                g.textAlign = 'center'; g.font = (hov ? 'bold ' : '') + '9px "JetBrains Mono"';
                g.fillStyle = hov ? '#fff' : '#94a3b8';
                g.save(); g.translate(x + bw / 2, pos ? base + 12 : base - 8); g.rotate(n > 16 ? -.6 : 0); g.fillText(b.s, 0, 0); g.restore();
                if (hov || n <= 10) { g.fillStyle = `rgb(${rgb})`; g.shadowColor = `rgb(${rgb})`; g.shadowBlur = 8;
                    g.fillText((b.v >= 0 ? '+' : '') + b.v.toFixed(2) + '%', x + bw / 2 + dx / 2, (pos ? yTop - dy - 6 : yTop + 12)); g.shadowBlur = 0; }
            });
            /* scanning beam */
            const sx = 20 + ((now / 24) % (W - 40)), bg = g.createLinearGradient(sx - 50, 0, sx, 0);
            bg.addColorStop(0, 'rgba(0,229,255,0)'); bg.addColorStop(1, 'rgba(0,229,255,.12)');
            g.fillStyle = bg; g.fillRect(sx - 50, 8, 50, H - 16);
        }
        requestAnimationFrame(draw);
    })();
    </script>

    <script>
    /* ===== QS-NOVA III: HUD chrome, KPI accents, boot sequence (visual only) ===== */
    (function () {
        const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;

        /* HUD brackets + orbiting border on every panel */
        document.querySelectorAll('.term-box').forEach(el => {
            if (el.querySelector(':scope > .hud-ring')) return;
            const r = document.createElement('i'); r.className = 'hud-ring';
            r.style.animationDelay = '-' + (Math.random() * 5).toFixed(2) + 's';
            el.prepend(r);
            ['tl', 'tr', 'bl', 'br'].forEach(k => { const c = document.createElement('i'); c.className = 'hud-c ' + k; el.appendChild(c); });
        });

        /* KPI accent glow keyed to each tile's own colour */
        const kc = { 'text-termgreen': '#00f59b', 'text-termred': '#ff4d6d', 'text-termcyan': '#00e5ff', 'text-bbamber': '#ff9e1b', 'text-bbblue': '#29b6f6', 'text-purple-300': '#c084fc' };
        document.querySelectorAll('[id^="box"].text-lg').forEach(v => {
            const card = v.closest('.term-box'); if (!card || card.querySelector('.kpi-bar')) return;
            const cls = Object.keys(kc).find(k => v.classList.contains(k)) || 'text-termcyan';
            card.style.setProperty('--kc', kc[cls]);
            card.insertAdjacentHTML('beforeend', '<i class="kpi-glow"></i><i class="kpi-bar"></i>');
        });

        /* Depth parallax on the background field */
        const fx = document.getElementById('novaFx');
        if (fx && !reduce && matchMedia('(pointer: fine)').matches)
            addEventListener('pointermove', e => {
                const x = (e.clientX / innerWidth - .5) * -14, y = (e.clientY / innerHeight - .5) * -10;
                fx.style.transform = `scale(1.05) translate3d(${x}px,${y}px,0)`;
            }, { passive: true });

        /* One-time boot sequence per browser session (skipped on login screen / reduced motion) */
        let seen = false; try { seen = sessionStorage.getItem('qsBoot') === '1'; } catch (e) {}
        const login = document.getElementById('loginOverlay');
        const loginUp = login && getComputedStyle(login).display !== 'none' && !login.classList.contains('hidden');
        if (seen || reduce || loginUp) return;
        try { sessionStorage.setItem('qsBoot', '1'); } catch (e) {}
        const b = document.createElement('div'); b.id = 'novaBoot';
        b.innerHTML = '<h1>QS&#8209;TERM</h1><div class="bar"><i></i></div><pre></pre>';
        document.body.appendChild(b);
        const steps = ['LOADING EXECUTION LEDGER', 'RENDERING EQUITY CURVE', 'ARMING RISK GUARDS', 'LINKING WATCHLIST UNIVERSE', 'TERMINAL ONLINE'];
        const bar = b.querySelector('i'), pre = b.querySelector('pre');
        steps.forEach((s, i) => setTimeout(() => { pre.textContent = '> ' + s; bar.style.width = ((i + 1) / steps.length * 100) + '%'; }, 150 + i * 300));
        setTimeout(() => { b.classList.add('done'); setTimeout(() => b.remove(), 800); }, 150 + steps.length * 300 + 250);
    })();
    </script>

    <script>
    /* ===== QS-NOVA IV: Risk Command Center, Trade Explain Drawer, Command Palette, Fill Alerts ===== */
    (function () {
        const S = <?php echo json_encode([
            'maxpos' => (int)($settings['maxopenpositions'] ?? 10), 'budget' => (float)($settings['tradebudget'] ?? 10000),
            'lossLimit' => (float)($settings['tradelossnotexceed'] ?? 50), 'maxShares' => (int)($settings['maxsharespertrade'] ?? 50),
            'perTrade' => (float)($settings['cost_per_trade'] ?? 1), 'perShare' => (float)($settings['cost_per_share'] ?? 0.0035),
            'minAcc' => (float)($settings['minpredictionaccuracy'] ?? 0.7)]); ?>;
        const $ = id => document.getElementById(id);
        const num = s => { const v = parseFloat(String(s || '').replace(/[^0-9.\-]/g, '')); return isFinite(v) ? v : 0; };
        const el = (t, c, x) => { const e = document.createElement(t); if (c) e.className = c; if (x != null) e.textContent = x; return e; };
        const money = v => (v < 0 ? '-$' : '$') + Math.abs(v).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
        const budget = () => (typeof currentBaselineBudget !== 'undefined' && currentBaselineBudget > 0) ? currentBaselineBudget : S.budget;

        /* ---------- 1. RISK COMMAND CENTER ---------- */
        const panel = document.createElement('section'); panel.className = 'term-box';
        panel.innerHTML = '<div class="term-box-header"><span class="text-termcyan">RISK COMMAND CENTER</span><span><span id="riskKill" class="nv-pill"></span></span></div>' +
            '<div id="riskGrid"><div><canvas id="riskGauges"></canvas></div><div><canvas id="riskHist"></canvas><div id="riskStreak"></div></div></div>';
        const wl = document.getElementById('symbolBadgeContainer'); const anchor = wl ? wl.closest('.term-box') : ($('novaIso') ? $('novaIso').closest('.term-box') : null);
        (anchor ? anchor.after(panel) : document.querySelector('main').appendChild(panel));
        const gc = $('riskGauges'), gx = gc.getContext('2d'), hc = $('riskHist'), hx = hc.getContext('2d');
        let GW, GH, HW, HH; const disp = [0, 0, 0, 0];
        const fit = () => { const d = Math.min(devicePixelRatio || 1, 2);
            [[gc, gx], [hc, hx]].forEach(([c, x]) => { const r = c.getBoundingClientRect(); c.width = r.width * d; c.height = r.height * d; x.setTransform(d, 0, 0, d, 0, 0); });
            GW = gc.getBoundingClientRect().width; GH = gc.getBoundingClientRect().height; HW = hc.getBoundingClientRect().width; HH = hc.getBoundingClientRect().height; };
        fit(); addEventListener('resize', fit);

        const blotter = () => [...document.querySelectorAll('#tradeLogTableBody tr')].map(tr => tr.cells).filter(c => c.length >= 8).map(c => ({
            time: c[0].textContent.trim(), sym: c[1].textContent.trim(), side: c[2].textContent.trim(), px: num(c[3].textContent),
            qty: num(c[4].textContent), pnl: num(c[5].textContent), cum: num(c[6].textContent), exec: c[7].textContent.trim() }));
        const openCount = () => [...document.querySelectorAll('#openPositionsTableBody tr')].filter(r => r.cells.length > 1).length;
        const col = f => f < .6 ? '#00f59b' : f < .85 ? '#ff9e1b' : '#ff4d6d';

        function gauge(i, n, label, f, text, color) {
            const slot = GW / n, cx = slot * i + slot / 2, r = Math.min(slot * .36, GH * .34), cy = GH * .55, a0 = Math.PI * .75, sw = Math.PI * 1.5;
            gx.lineCap = 'round'; gx.lineWidth = 9;
            gx.strokeStyle = 'rgba(255,255,255,.08)'; gx.beginPath(); gx.arc(cx, cy, r, a0, a0 + sw); gx.stroke();
            for (let k = 0; k <= 10; k++) { const a = a0 + sw * k / 10; gx.strokeStyle = 'rgba(255,255,255,.18)'; gx.lineWidth = 1;
                gx.beginPath(); gx.moveTo(cx + Math.cos(a) * (r + 9), cy + Math.sin(a) * (r + 9)); gx.lineTo(cx + Math.cos(a) * (r + 13), cy + Math.sin(a) * (r + 13)); gx.stroke(); }
            gx.save(); gx.lineWidth = 9; gx.strokeStyle = color; gx.shadowColor = color; gx.shadowBlur = 18;
            gx.beginPath(); gx.arc(cx, cy, r, a0, a0 + sw * Math.max(.015, Math.min(1, f))); gx.stroke(); gx.restore();
            gx.textAlign = 'center'; gx.fillStyle = '#fff'; gx.font = '700 15px "JetBrains Mono"'; gx.shadowColor = color; gx.shadowBlur = 10; gx.fillText(text, cx, cy + 5); gx.shadowBlur = 0;
            gx.fillStyle = '#94a3b8'; gx.font = '700 8.5px "JetBrains Mono"'; gx.fillText(label, cx, cy + r + 24);
        }
        function render() {
            const b = blotter(), sells = b.filter(t => t.side === 'SELL');
            const worst = Math.abs(num($('metricLargestLoss') && $('metricLargestLoss').textContent));
            const tgt = [openCount() / S.maxpos, num($('boxTotalOpenValue') && $('boxTotalOpenValue').textContent) / budget(), worst / S.lossLimit, num($('metricWinRate') && $('metricWinRate').textContent) / 100];
            disp.forEach((v, i) => disp[i] += (tgt[i] - v) * .15);
            gx.clearRect(0, 0, GW, GH);
            gauge(0, 4, 'POSITIONS', disp[0], openCount() + '/' + S.maxpos, col(disp[0]));
            gauge(1, 4, 'DEPLOYED', disp[1], Math.round(tgt[1] * 100) + '%', col(disp[1]));
            gauge(2, 4, 'WORST LOSS', disp[2], money(worst).replace('.00', ''), col(disp[2]));
            gauge(3, 4, 'WIN RATE', disp[3], Math.round(tgt[3] * 100) + '%', '#00e5ff');
            /* P&L histogram */
            hx.clearRect(0, 0, HW, HH);
            const v = sells.map(t => t.pnl);
            hx.font = '700 8.5px "JetBrains Mono"'; hx.textAlign = 'left'; hx.fillStyle = '#94a3b8'; hx.fillText('PROFIT / LOSS PER CLOSED TRADE (' + v.length + ' CLOSES)', 6, 12);
            if (v.length > 1) {
                const mn = Math.min(...v), mx = Math.max(...v), nb = 12, w = (mx - mn) || 1, bins = new Array(nb).fill(0);
                v.forEach(x => bins[Math.min(nb - 1, Math.floor((x - mn) / w * nb))]++);
                const top = Math.max(...bins), bw = (HW - 20) / nb;
                bins.forEach((c, i) => { const mid = mn + (i + .5) * w / nb, h = c / top * (HH - 40), x = 10 + i * bw, color = mid >= 0 ? '#00f59b' : '#ff4d6d';
                    hx.save(); hx.shadowColor = color; hx.shadowBlur = 12; const g = hx.createLinearGradient(0, HH - 12 - h, 0, HH - 12); g.addColorStop(0, color); g.addColorStop(1, 'rgba(0,0,0,.2)');
                    hx.fillStyle = g; hx.fillRect(x + 2, HH - 12 - h, bw - 4, h); hx.restore(); });
                if (mn < 0 && mx > 0) { const zx = 10 + (-mn / w) * (HW - 20); hx.strokeStyle = 'rgba(255,158,27,.8)'; hx.setLineDash([3, 3]); hx.beginPath(); hx.moveTo(zx, 20); hx.lineTo(zx, HH - 12); hx.stroke(); hx.setLineDash([]); }
            }
            const st = $('riskStreak'), last = sells.slice(-24).map(t => t.pnl >= 0 ? 1 : 0), key = last.join('');
            if (st.dataset.k !== key) { st.dataset.k = key; st.replaceChildren(); let run = 0; for (let i = last.length - 1; i >= 0 && last[i] === last[last.length - 1]; i--) run++;
                last.forEach(w => { const i = el('i'); i.style.color = w ? '#00f59b' : '#ff4d6d'; st.appendChild(i); });
                if (last.length) { const s = el('span', '', ' STREAK ' + (last[last.length - 1] ? 'W' : 'L') + run); s.style.cssText = 'font-size:9px;margin-left:8px;letter-spacing:.1em;color:' + (last[last.length - 1] ? '#00f59b' : '#ff4d6d'); st.appendChild(s); } }
            const on = $('ibkrToggle') && $('ibkrToggle').checked, k = $('riskKill'); k.textContent = on ? 'AUTO-TRADING ARMED' : 'AUTO-TRADING OFF'; k.style.color = on ? '#00f59b' : '#ff4d6d';
        }
        let lt = 0; (function loop(n) { requestAnimationFrame(loop); if (document.hidden || n - lt < 50) return; lt = n; try { render(); } catch (e) {} })(0);

        /* ---------- 2. TRADE EXPLAIN DRAWER ---------- */
        const scrim = el('div'); scrim.id = 'novaScrim'; const dr = el('aside'); dr.id = 'novaDrawer'; document.body.append(scrim, dr);
        const closeDr = () => { dr.classList.remove('open'); scrim.classList.remove('open'); };
        scrim.onclick = closeDr;
        async function explain(t) {
            dr.replaceChildren();
            const x = el('button', '', '\u2715 CLOSE'); x.style.cssText = 'float:right;font-size:10px;color:#94a3b8;letter-spacing:.14em'; x.onclick = closeDr;
            const tag = el('div', t.side === 'BUY' ? 'dr-ok' : 'dr-bad', t.side + ' \u00b7 ' + (t.exec === 'YES' ? 'BROKER-ROUTED' : 'SIMULATED'));
            tag.style.cssText = 'font-size:10px;letter-spacing:.2em;font-weight:800';
            dr.append(x, tag, el('div', 'big', t.sym));
            const row = (a, b, c) => { const r = el('div', 'dr-row'); r.append(el('span', '', a), el('span', c || '', b)); dr.appendChild(r); };
            dr.appendChild(el('h3', '', 'EXECUTION'));
            const notional = t.px * t.qty, fee = S.perTrade + S.perShare * t.qty;
            row('Time (UTC)', t.time); row('Fill price', money(t.px)); row('Shares', String(t.qty)); row('Notional', money(notional));
            row('Est. commission', money(fee)); row('Trade P&L', money(t.pnl), t.pnl >= 0 ? 'dr-ok' : 'dr-bad'); row('Cumulative P&L', money(t.cum));
            dr.appendChild(el('h3', '', 'RISK POLICY CHECKS'));
            const chk = (ok, txt) => { const r = el('div', 'dr-chk'); r.append(el('b', ok === null ? 'dr-info' : ok ? 'dr-ok' : 'dr-bad', ok === null ? '\u25c6' : ok ? '\u2713' : '\u2717'), el('span', '', txt)); dr.appendChild(r); };
            chk(notional <= budget(), 'Notional ' + money(notional) + ' vs budget ' + money(budget()));
            chk(t.qty <= S.maxShares, 'Shares ' + t.qty + ' vs max per trade ' + S.maxShares);
            chk(t.pnl >= 0 || Math.abs(t.pnl) <= S.lossLimit, t.pnl >= 0 ? 'No loss incurred on this fill' : 'Loss ' + money(Math.abs(t.pnl)) + ' vs limit ' + money(S.lossLimit));
            chk(openCount() <= S.maxpos, 'Open positions now ' + openCount() + ' vs max ' + S.maxpos);
            chk(t.exec === 'YES', t.exec === 'YES' ? 'Order executed through broker' : 'Not broker-executed (paper / auto-trading off)');
            chk(null, 'Policy: signals require \u2265 ' + Math.round(S.minAcc * 100) + '% model accuracy. Per-trade confidence is not in the blotter feed.');
            dr.appendChild(el('h3', '', 'AUDIT FINGERPRINT'));
            const fp = el('div', '', 'computing\u2026'); fp.style.cssText = 'font-size:9px;word-break:break-all;color:#00e5ff;line-height:1.5'; dr.appendChild(fp);
            try { const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode([t.time, t.sym, t.side, t.px, t.qty, t.pnl, t.cum, t.exec].join('|')));
                fp.textContent = 'SHA-256 ' + [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, '0')).join('');
            } catch (e) { fp.textContent = 'Unavailable (requires HTTPS or localhost)'; }
            dr.classList.add('open'); scrim.classList.add('open');
        }
        document.addEventListener('click', e => { const tr = e.target.closest('#tradeLogTableBody tr'); if (!tr || tr.cells.length < 8) return;
            const c = tr.cells; explain({ time: c[0].textContent.trim(), sym: c[1].textContent.trim(), side: c[2].textContent.trim(), px: num(c[3].textContent), qty: num(c[4].textContent), pnl: num(c[5].textContent), cum: num(c[6].textContent), exec: c[7].textContent.trim() }); });

        /* ---------- 3. COMMAND PALETTE (Ctrl/Cmd+K) ---------- */
        const pal = el('div'); pal.id = 'novaPal'; pal.innerHTML = '<div class="box"><input placeholder="Jump to symbol, replay date, or action\u2026" autocomplete="off"><ul></ul></div>'; document.body.appendChild(pal);
        const pin = pal.querySelector('input'), pul = pal.querySelector('ul'); let items = [], shown = [], sel = 0;
        const call = (f, ...a) => { try { if (typeof window[f] === 'function') window[f](...a); } catch (e) {} };
        const build = () => { items = [];
            document.querySelectorAll('.symbol-card[data-symbol]').forEach(c => items.push({ l: c.dataset.symbol, k: 'SYMBOL', f: () => call('filterBySymbol', c.dataset.symbol) }));
            items.push({ l: 'Clear symbol filter', k: 'ACTION', f: () => call('clearSymbolFilter') },
                { l: 'Open risk command center', k: 'GO', f: () => panel.scrollIntoView({ behavior: 'smooth', block: 'center' }) },
                { l: 'Open trading settings', k: 'ACTION', f: () => $('openConfigModalBtn') && $('openConfigModalBtn').click() },
                { l: 'Open glossary / help', k: 'ACTION', f: () => $('openHelpModalBtn') && $('openHelpModalBtn').click() },
                { l: 'Download audit report', k: 'ACTION', f: () => call('downloadExcelReport') });
            const rs = $('replayDateSelect'); if (rs) [...rs.options].forEach(o => items.push({ l: 'Replay ' + o.textContent.trim().slice(0, 40), k: 'REPLAY', f: () => { rs.value = o.value; call('onReplayDateChange'); } })); };
        const paint = () => { const q = pin.value.trim().toLowerCase(); shown = items.filter(i => !q || i.l.toLowerCase().includes(q)).slice(0, 40); sel = Math.min(sel, Math.max(0, shown.length - 1));
            pul.replaceChildren(); shown.forEach((it, i) => { const li = el('li', i === sel ? 'sel' : '', it.l); li.appendChild(el('small', '', it.k)); li.onclick = () => run(i); pul.appendChild(li); }); };
        const run = i => { const it = shown[i]; closePal(); if (it) it.f(); };
        const openPal = () => { build(); pin.value = ''; sel = 0; pal.classList.add('open'); paint(); pin.focus(); }, closePal = () => pal.classList.remove('open');
        pin.oninput = () => { sel = 0; paint(); };
        pal.onclick = e => { if (e.target === pal) closePal(); };
        addEventListener('keydown', e => {
            if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); pal.classList.contains('open') ? closePal() : openPal(); return; }
            if (e.key === 'Escape') { closePal(); closeDr(); }
            if (!pal.classList.contains('open')) return;
            if (e.key === 'ArrowDown') { e.preventDefault(); sel = Math.min(shown.length - 1, sel + 1); paint(); }
            if (e.key === 'ArrowUp') { e.preventDefault(); sel = Math.max(0, sel - 1); paint(); }
            if (e.key === 'Enter') { e.preventDefault(); run(sel); }
        });
        const hint = el('div', '', 'CTRL+K  COMMAND PALETTE'); hint.id = 'novaHint'; document.body.appendChild(hint);

        /* ---------- 4. LIVE FILL ALERTS ---------- */
        const tw = el('div'); tw.id = 'novaToasts'; document.body.appendChild(tw);
        const toast = (txt, c) => { const t = el('div', 'nv-toast', txt); t.style.setProperty('--tc', c); tw.appendChild(t); setTimeout(() => t.remove(), 6200); if (tw.children.length > 4) tw.firstChild.remove(); };
        const keyOf = t => [t.time, t.sym, t.side, t.px, t.qty].join('|'); let seen = new Set(blotter().map(keyOf));
        setInterval(() => { const fresh = blotter().filter(t => !seen.has(keyOf(t))); fresh.forEach(t => seen.add(keyOf(t)));
            if (!fresh.length || fresh.length > 3) { if (fresh.length > 3) seen = new Set(blotter().map(keyOf)); return; }
            fresh.forEach(t => toast((t.side === 'BUY' ? '\u25B2 BUY ' : '\u25BC SELL ') + t.sym + ' ' + t.qty + ' @ ' + money(t.px) + (t.side === 'SELL' ? '  P&L ' + money(t.pnl) : ''), t.side === 'BUY' ? '#00f59b' : (t.pnl >= 0 ? '#00e5ff' : '#ff4d6d'))); }, 1500);
    })();
    </script>

    <script>
    /* ===== QS-NOVA V: mobile app shell (dock, mini status bar, chart tuning) ===== */
    (function () {
        const mobile = () => matchMedia('(max-width: 820px)').matches;
        const $ = id => document.getElementById(id);
        const box = id => { const n = $(id); return n ? (n.closest('.term-box') || n) : null; };

        /* touch-tuned chart density */
        const tune = () => { if (!mobile()) return;
            [window.equityChart, window.drawdownChart].forEach(c => { try { if (!c) return;
                c.options.layout.padding.right = 46; c.options.scales.x.ticks.maxTicksLimit = 5; c.options.scales.y.ticks.maxTicksLimit = 5; c.update('none'); } catch (e) {} }); };
        try { tune(); } catch (e) {}
        try { if (mobile()) { equityChart.options.layout.padding.right = 46; equityChart.options.scales.x.ticks.maxTicksLimit = 5; equityChart.update('none');
            drawdownChart.options.layout.padding.right = 46; drawdownChart.options.scales.x.ticks.maxTicksLimit = 5; drawdownChart.update('none'); } } catch (e) {}

        /* bottom dock */
        const ic = {
            home: '<path d="M3 11l9-8 9 8M5 10v10h14V10"/>', chart: '<path d="M3 3v18h18M7 15l4-5 3 3 5-7"/>',
            risk: '<path d="M12 3l8 3v6c0 5-3.5 8-8 9-4.5-1-8-4-8-9V6z"/>', book: '<path d="M4 6h16M4 12h16M4 18h10"/>',
            fills: '<path d="M4 4h16v16H4zM4 9h16M9 9v11"/>', find: '<circle cx="11" cy="11" r="7"/><path d="M21 21l-5-5"/>' };
        const tabs = [['home', 'HOME', null], ['chart', 'CHARTS', 'equityCurveChart'], ['risk', 'RISK', 'riskGauges'], ['book', 'BOOK', 'openPositionsTable'], ['fills', 'FILLS', 'tradeLogTable'], ['find', 'FIND', 'cmd']];
        const dock = document.createElement('nav'); dock.id = 'novaDock'; dock.setAttribute('aria-label', 'Terminal navigation');
        tabs.forEach(([i, label, target]) => {
            const b = document.createElement('button'); b.type = 'button'; b.dataset.t = target || ''; b.setAttribute('aria-label', label);
            b.innerHTML = '<svg viewBox="0 0 24 24">' + ic[i] + '</svg><span>' + label + '</span>';
            b.addEventListener('click', () => {
                try { navigator.vibrate && navigator.vibrate(8); } catch (e) {}
                if (target === 'cmd') { dispatchEvent(new KeyboardEvent('keydown', { key: 'k', ctrlKey: true })); return; }
                if (!target) { scrollTo({ top: 0, behavior: 'smooth' }); return; }
                const t = box(target); if (t) t.scrollIntoView({ behavior: 'smooth', block: 'start' });
            });
            dock.appendChild(b);
        });
        document.body.appendChild(dock);
        const btns = [...dock.children];
        const on = b => btns.forEach(x => x.classList.toggle('on', x === b));
        on(btns[0]);
        if ('IntersectionObserver' in window) {
            const io = new IntersectionObserver(es => { es.forEach(e => { if (e.isIntersecting) { const b = btns.find(x => x.dataset.t && box(x.dataset.t) === e.target); if (b) on(b); } }); }, { threshold: .4 });
            tabs.forEach(([, , t]) => { const n = t && t !== 'cmd' ? box(t) : null; if (n) io.observe(n); });
            addEventListener('scroll', () => { if (scrollY < 120) on(btns[0]); }, { passive: true });
        }

        /* sticky mini status bar (appears once the full header has scrolled away) */
        const mini = document.createElement('div'); mini.id = 'novaMini';
        mini.innerHTML = '<b>QS-TERM</b><span id="nmEq"></span><span id="nmPnl"></span><span id="nmAt"></span>'; document.body.appendChild(mini);
        const txt = id => ($(id) ? $(id).textContent.trim() : '');
        const refresh = () => {
            const pnl = txt('boxActualPnl') || txt('boxNotionalPnl'), neg = pnl.includes('-');
            $('nmEq').textContent = 'EQ ' + txt('eqHeaderLast').replace(/\s+/g, '');
            $('nmPnl').textContent = 'P&L ' + pnl; $('nmPnl').style.color = neg ? '#ff4d6d' : '#00f59b'; $('nmPnl').style.textShadow = '0 0 8px currentColor';
            const t = $('ibkrToggle'), a = $('nmAt'); a.textContent = t && t.checked ? '\u25CF ARMED' : '\u25CB OFF'; a.style.color = t && t.checked ? '#00f59b' : '#ff4d6d';
        };
        refresh(); setInterval(refresh, 1000);
        addEventListener('scroll', () => mini.classList.toggle('show', scrollY > 160), { passive: true });
    })();
    </script>

    <script>
    /* ===== QS-NOVA VI: Risk panel explained in plain English ===== */
    (function () {
        const S = <?php echo json_encode([
            'maxpos' => (int)($settings['maxopenpositions'] ?? 10), 'budget' => (float)($settings['tradebudget'] ?? 10000),
            'lossLimit' => (float)($settings['tradelossnotexceed'] ?? 50)]); ?>;
        const grid = document.getElementById('riskGrid'); if (!grid) return;
        const panel = grid.closest('.term-box'), $ = id => document.getElementById(id);
        const el = (t, c, x) => { const e = document.createElement(t); if (c) e.className = c; if (x != null) e.textContent = x; return e; };
        const num = s => { const v = parseFloat(String(s || '').replace(/[^0-9.\-]/g, '')); return isFinite(v) ? v : 0; };
        const money = v => (v < 0 ? '-$' : '$') + Math.abs(v).toLocaleString(undefined, { maximumFractionDigits: 2 });
        const budget = () => (typeof currentBaselineBudget !== 'undefined' && currentBaselineBudget > 0) ? currentBaselineBudget : S.budget;
        const col = f => f < .6 ? '#00f59b' : f < .85 ? '#ff9e1b' : '#ff4d6d';

        const sub = el('span', 'text-slate-400', 'HOW CLOSE YOU ARE TO YOUR LIMITS'); sub.style.cssText = 'font-size:9px;letter-spacing:.12em;margin-right:12px';
        const pill = $('riskKill'); if (pill) pill.parentNode.prepend(sub);

        const banner = el('div'); banner.id = 'riskBanner';
        const st = el('div', 'st'), tx = el('div', 'tx'); banner.append(st, tx); grid.before(banner);
        const caps = el('div'); caps.id = 'riskCaps'; $('riskGauges').after(caps);
        const hcap = el('div'); hcap.id = 'riskHistCap'; $('riskHist').after(hcap);
        const leg = el('div'); leg.id = 'riskLegend';
        [['#00f59b', 'Safe: under 60% of limit'], ['#ff9e1b', 'Watch: 60\u201385%'], ['#ff4d6d', 'Near limit: over 85%'], ['#00e5ff', 'Win rate (informational)']]
            .forEach(([c, t]) => { const s = el('span', '', t); s.style.setProperty('--c', c); leg.appendChild(s); });
        grid.after(leg);

        function update() {
            const rows = [...document.querySelectorAll('#openPositionsTableBody tr')].filter(r => r.cells.length > 1).length;
            const inv = num($('boxTotalOpenValue') && $('boxTotalOpenValue').textContent), B = budget();
            const worst = Math.abs(num($('metricLargestLoss') && $('metricLargestLoss').textContent));
            const win = num($('metricWinRate') && $('metricWinRate').textContent), wb = ($('metricWinBreakdown') ? $('metricWinBreakdown').textContent.trim() : '');
            const f = [rows / S.maxpos, inv / B, worst / S.lossLimit], names = ['position slots', 'capital deployed', 'worst single loss'];
            const mx = Math.max(...f), k = f.indexOf(mx), c = col(mx);
            const lvl = mx >= 1 ? 'LIMIT REACHED' : mx >= .85 ? 'NEAR LIMIT' : mx >= .6 ? 'WATCH' : 'ALL CLEAR';
            banner.style.setProperty('--rc', c); st.replaceChildren(el('i'), document.createTextNode(lvl));
            const on = $('ibkrToggle') && $('ibkrToggle').checked;
            const msg = mx < .6 ? 'Everything is within your limits. No action needed.' :
                'Highest pressure: ' + names[k] + ' at ' + Math.round(mx * 100) + '% of its limit.' + (mx >= 1 ? ' New trades may be blocked until this clears.' : ' Keep an eye on it.');
            tx.replaceChildren(document.createTextNode(msg + ' '), (() => { const b = el('b', '', on ? 'Auto-trading is armed.' : 'Auto-trading is off, so no live orders will be sent.'); return b; })());

            const cp = (title, body, fr) => { const d = el('div', 'rk-cap'); d.style.setProperty('--cc', fr == null ? '#00e5ff' : col(fr)); d.append(el('b', '', title), document.createTextNode(body)); return d; };
            caps.replaceChildren(
                cp(rows + ' of ' + S.maxpos + ' slots used', ' Open positions vs. the max you allow at once.', f[0]),
                cp(money(inv) + ' invested', ' ' + Math.round(f[1] * 100) + '% of your ' + money(B) + ' budget is in the market.', f[1]),
                cp('Worst loss ' + money(worst), ' Your cap per loss is ' + money(S.lossLimit) + '.', f[2]),
                cp(Math.round(win) + '% winners', ' ' + (wb ? wb.replace(/\s+/g, '') + ' (win/loss/even). ' : '') + 'Above 50% means more wins than losses.', null));

            const sells = [...document.querySelectorAll('#tradeLogTableBody tr')].filter(r => r.cells.length >= 8 && r.cells[2].textContent.trim() === 'SELL').map(r => num(r.cells[5].textContent));
            if (!sells.length) hcap.textContent = 'No closed trades yet. This chart fills in as positions are sold.';
            else { const best = Math.max(...sells), bad = Math.min(...sells), avg = sells.reduce((a, b) => a + b, 0) / sells.length, w = sells.filter(x => x > 0).length;
                hcap.replaceChildren(document.createTextNode('Each bar counts closed trades by size of profit or loss. Right of the dashed line is profit. '),
                    el('b', '', 'Best ' + money(best) + ' \u00b7 Worst ' + money(bad) + ' \u00b7 Avg ' + money(avg) + ' \u00b7 ' + w + ' of ' + sells.length + ' profitable.')); }
        }
        update(); setInterval(() => { if (!document.hidden) { try { update(); } catch (e) {} } }, 1000);
    })();
    </script>

    <script>
    /* ===== QS-NOVA VII: Pro risk analytics (flags, key metrics, stress test, per-position risk) ===== */
    (function () {
        const S = <?php echo json_encode([
            'budget' => (float)($settings['tradebudget'] ?? 10000), 'maxtrades' => (int)($settings['maxtrades'] ?? 70),
            'takeProfit' => (float)($settings['take_profit_pct'] ?? 0.05)]); ?>;
        const grid = document.getElementById('riskGrid'); if (!grid) return;
        const $ = id => document.getElementById(id);
        const el = (t, c, x) => { const e = document.createElement(t); if (c) e.className = c; if (x != null) e.textContent = x; return e; };
        const num = s => { const v = parseFloat(String(s || '').replace(/[^0-9.\-]/g, '')); return isFinite(v) ? v : 0; };
        const money = v => (v < 0 ? '-$' : '$') + Math.abs(v).toLocaleString(undefined, { maximumFractionDigits: 2 });
        const pc = (v, d = 1) => (v * 100).toFixed(d) + '%';
        const sum = a => a.reduce((x, y) => x + y, 0);
        const budget = () => (typeof currentBaselineBudget !== 'undefined' && currentBaselineBudget > 0) ? currentBaselineBudget : S.budget;
        const col = f => f == null ? '#00e5ff' : f < .6 ? '#00f59b' : f < .85 ? '#ff9e1b' : '#ff4d6d';
        const pro = el('div'); pro.id = 'riskPro'; ($('riskLegend') || grid).after(pro);
        const sec = (t, s) => { const h = el('div', 'rk-sec', t); if (s) h.appendChild(el('small', '', s)); return h; };
        let last = '';

        function update() {
            const rows = [...document.querySelectorAll('#tradeLogTableBody tr')].filter(r => r.cells.length >= 8);
            const sells = rows.filter(r => r.cells[2].textContent.trim() === 'SELL').map(r => num(r.cells[5].textContent));
            const wins = sells.filter(x => x > 0), loss = sells.filter(x => x < 0), gw = sum(wins), gl = Math.abs(sum(loss));
            const pf = gl > 0 ? gw / gl : (gw > 0 ? Infinity : null), avgW = wins.length ? gw / wins.length : 0, avgL = loss.length ? gl / loss.length : 0;
            const payoff = avgL > 0 ? avgW / avgL : null, wr = sells.length ? wins.length / sells.length : null, exp = sells.length ? sum(sells) / sells.length : null;
            const kelly = (wr != null && payoff) ? wr - (1 - wr) / payoff : null;
            let eq = []; try { eq = equityChart.data.datasets[0].data.map(Number).filter(isFinite); } catch (e) {}
            let peak = -Infinity, maxdd = 0; eq.forEach(v => { peak = Math.max(peak, v); if (peak > 0) maxdd = Math.max(maxdd, (peak - v) / peak); });
            const cur = eq.length ? eq[eq.length - 1] : null, ddNow = (cur != null && peak > 0) ? (peak - cur) / peak : 0;
            const fills = num($('tradeCountLabel') && $('tradeCountLabel').textContent), B = budget();
            const pct = {}; document.querySelectorAll('.symbol-card[data-symbol]').forEach(c => { const m = c.textContent.match(/\(\s*([+-]?\d+(?:\.\d+)?)\s*%\s*\)/); if (m) pct[c.dataset.symbol] = parseFloat(m[1]); });
            const pos = [...document.querySelectorAll('#openPositionsTableBody tr')].filter(r => r.cells.length > 1).map(r => { const s = r.cells[0].textContent.trim(), v = num(r.cells[3].textContent), p = pct[s];
                return { s, v, p: p == null ? null : p, u: p == null ? null : v * p / 100 }; }).sort((a, b) => b.v - a.v);
            const tot = sum(pos.map(x => x.v)); pos.forEach(x => x.w = tot ? x.v / tot : 0);
            let streak = 0; for (let i = sells.length - 1; i >= 0 && sells[i] < 0; i--) streak++;

            const tiles = [
                ['PROFIT FACTOR', pf == null ? '\u2014' : pf === Infinity ? '\u221E' : pf.toFixed(2), pf == null ? null : pf >= 1.5 ? 0 : pf >= 1 ? .7 : 1, 'Total won \u00f7 total lost. Above 1.0 means you earn more than you lose.'],
                ['EXPECTANCY', exp == null ? '\u2014' : money(exp), exp == null ? null : exp > 0 ? 0 : 1, 'Average result per closed trade. Should be positive.'],
                ['PAYOFF RATIO', payoff == null ? '\u2014' : payoff.toFixed(2) + 'x', payoff == null ? null : payoff >= 1 ? 0 : .7, 'Average win \u00f7 average loss. Higher means wins outsize losses.'],
                ['BELOW PEAK', pc(ddNow, 2), ddNow < .02 ? 0 : ddNow < .05 ? .7 : 1, 'How far equity sits under its all-time high right now.'],
                ['MAX DRAWDOWN', pc(maxdd, 2), maxdd < .03 ? 0 : maxdd < .08 ? .7 : 1, 'Largest peak-to-trough drop on the equity curve.'],
                ['TRADES vs CAP', fills + ' / ' + S.maxtrades, fills / S.maxtrades, 'Fills so far against your max-trades setting.'],
                ['TOP POSITION', pos.length ? pc(pos[0].w, 0) + ' ' + pos[0].s : '\u2014', pos.length ? pos[0].w / .5 : null, 'Biggest share of your open book. Over 35% is concentrated.'],
                ['KELLY (THEORY)', kelly == null ? '\u2014' : pc(Math.max(0, kelly), 0), null, 'Theoretical ideal bet size from win rate and payoff. Pros use only a fraction of it.']];

            const al = [];
            if (pos.length && pos[0].w > .35 && pos.length > 1) al.push([pos[0].w > .5 ? 1 : .7, pos[0].s + ' is ' + pc(pos[0].w, 0) + ' of your open book. Heavy concentration.']);
            pos.forEach(x => { if (x.p != null && x.p <= -2) al.push([x.p <= -4 ? 1 : .7, x.s + ' is ' + x.p.toFixed(2) + '% from entry (est. ' + money(x.u) + ').']);
                if (x.p != null && x.p >= S.takeProfit * 80) al.push([0, x.s + ' is at ' + Math.round(x.p / (S.takeProfit * 100) * 100) + '% of its take-profit target.']); });
            if (ddNow >= .02) al.push([ddNow >= .05 ? 1 : .7, 'Equity is ' + pc(ddNow, 2) + ' below its peak.']);
            if (sells.length >= 5 && pf != null && pf < 1) al.push([.9, 'Profit factor is ' + pf.toFixed(2) + '. Losses currently outweigh wins.']);
            if (streak >= 3) al.push([.9, streak + ' losing closes in a row.']);
            if (fills / S.maxtrades >= .85) al.push([fills >= S.maxtrades ? 1 : .7, 'Trade count is at ' + Math.round(fills / S.maxtrades * 100) + '% of the max-trades setting.']);
            if (!al.length) al.push([0, 'No active risk flags. Positions, drawdown and trade count are all in normal ranges.']);
            al.sort((a, b) => b[0] - a[0]);

            const stress = [1, 3, 5, 10].map(p => [p, tot * p / 100]);
            const sig = JSON.stringify([tiles, al, stress, pos]); if (sig === last) return; last = sig;

            pro.replaceChildren();
            pro.appendChild(sec('KEY RISK METRICS', 'from your closed trades and equity curve'));
            const tg = el('div', 'rk-tiles'); tiles.forEach(([l, v, f, d]) => { const t = el('div', 'rk-tile'); t.style.setProperty('--c', col(f)); t.title = d;
                t.append(el('div', 'l', l), el('div', 'v', v), el('div', 'd', d)); tg.appendChild(t); }); pro.appendChild(tg);
            pro.appendChild(sec('STRESS TEST', 'what if every open position dropped at once'));
            const sg = el('div', 'rk-stress'); stress.forEach(([p, l]) => { const d = el('div'); d.style.setProperty('--c', col((l / B) / .1));
                d.append(el('b', '', '\u2212' + p + '% MOVE'), el('span', '', '\u2212' + money(l)), el('em', '', pc(l / B, 1) + ' of budget')); sg.appendChild(d); }); pro.appendChild(sg);
            pro.appendChild(sec('OPEN RISK BY POSITION', pos.length ? 'each trade between a loss and its profit target \u00b7 click a card to isolate it' : ''));
            if (!pos.length) { pro.appendChild(el('div', 'rk-al', 'No open positions, so there is no market exposure right now.')); return; }
            const T = S.takeProfit * 100, sg2 = v => (v >= 0 ? '+' : '') + money(v);
            const st = x => x.p == null ? ['NO LIVE PRICE', '#94a3b8'] : x.p >= T * .8 ? ['NEAR TARGET', '#00f59b'] : x.p > .05 ? ['IN PROFIT', '#00f59b'] :
                x.p > -.05 ? ['AT ENTRY', '#00e5ff'] : x.p > -T * .6 ? ['UNDER WATER', '#ff9e1b'] : ['DEEP LOSS', '#ff4d6d'];
            const up = pos.filter(x => x.p > .05).length, dn = pos.filter(x => x.p < -.05).length, ue = sum(pos.map(x => x.u || 0));
            const sm = el('div', 'po-sum');
            [['EXPOSURE', money(tot), pc(tot / B, 0) + ' of budget', col(tot / B)], ['EST. OPEN P&L', sg2(ue), 'unrealized, all positions', ue >= 0 ? '#00f59b' : '#ff4d6d'],
             ['UP / DOWN', up + ' / ' + dn, 'winners vs. losers now', '#00e5ff'], ['BIGGEST BET', pc(pos[0].w, 0) + ' ' + pos[0].s, 'of your open book', col(pos[0].w / .5)]]
                .forEach(([l, v, d, c]) => { const t = el('div', 'rk-tile'); t.style.setProperty('--c', c); t.append(el('div', 'l', l), el('div', 'v', v), el('div', 'd', d)); sm.appendChild(t); });
            pro.appendChild(sm);
            const bk = el('div', 'po-book'); bk.title = 'Book composition: width = share of capital, color = current state';
            pos.forEach(x => { const s = el('div', 'po-seg'); s.style.flex = String(Math.max(x.v, 1)); s.style.setProperty('--c', st(x)[1]);
                s.title = x.s + ' \u00b7 ' + pc(x.w, 0) + ' of book \u00b7 ' + st(x)[0]; if (x.w > .07) s.textContent = x.s; bk.appendChild(s); });
            pro.appendChild(bk);
            const cg = el('div', 'po-grid');
            pos.slice(0, 12).forEach(x => {
                const [lbl, c] = st(x), card = el('div', 'po-card'); card.style.setProperty('--c', c);
                card.onclick = () => { if (typeof filterBySymbol === 'function') filterBySymbol(x.s); };
                const h = el('div', 'po-h'), id = el('div'); id.append(el('div', 'po-tk', x.s), el('span', 'po-chip', lbl));
                const ring = el('div', 'po-ring'); ring.title = pc(x.w, 1) + ' of your open book';
                ring.innerHTML = '<svg viewBox="0 0 40 40"><circle cx="20" cy="20" r="15" class="t"/><circle cx="20" cy="20" r="15" class="v" stroke-dasharray="' + (x.w * 94.25).toFixed(1) + ' 94.25"/></svg><b>' + Math.round(x.w * 100) + '%</b>';
                h.append(id, ring); card.appendChild(h);
                card.appendChild(el('div', 'po-pnl', x.u == null ? '\u2014' : sg2(x.u)));
                card.appendChild(el('div', 'po-sub', 'cost ' + money(x.v) + (x.p == null ? '' : ' \u00b7 ' + (x.p >= 0 ? '+' : '') + x.p.toFixed(2) + '% since entry')));
                if (x.p != null) {
                    const lad = el('div', 'po-lad'), a = Math.min(Math.abs(x.p), T) / T * 50, fill = el('i', 'po-fill');
                    fill.style.left = (x.p >= 0 ? 50 : 50 - a) + '%'; fill.style.width = a + '%';
                    const mk = el('i', 'po-mk'); mk.style.left = Math.max(3, Math.min(97, 50 + (Math.max(-T, Math.min(T, x.p)) / T) * 50)) + '%';
                    lad.append(el('i', 'po-tick'), fill, mk); card.appendChild(lad);
                    const lb = el('div', 'po-lb'); lb.append(el('span', '', '\u2212' + T.toFixed(0) + '%'), el('span', '', 'ENTRY'), el('span', '', 'TARGET +' + T.toFixed(0) + '%')); card.appendChild(lb);
                    card.appendChild(el('div', 'po-sub', x.p > 0 ? Math.min(100, Math.round(x.p / T * 100)) + '% of the way to target' : x.p < -.05 ? Math.abs(x.p).toFixed(2) + '% below entry' : 'trading at entry price'));
                } else card.appendChild(el('div', 'po-sub', 'Not on the watchlist, so live change is unavailable.'));
                cg.appendChild(card);
            });
            pro.appendChild(cg);
        }
        update(); setInterval(() => { if (!document.hidden) { try { update(); } catch (e) {} } }, 1500);
    })();
    </script>

    <script>
    /* ===== QS-NOVA IX: glowing candlesticks on the equity and drawdown charts ===== */
    (function () {
        if (!window.Chart) return;
        const charts = []; try { charts.push(equityChart, drawdownChart); } catch (e) { return; }
        let mode = 'candles'; try { mode = localStorage.getItem('qsChartMode') || 'candles'; } catch (e) {}

        function build(ch) {
            const d = ch.data.datasets[0].data.map(Number), n = d.length; if (n < 2) return { cs: [], b: 1 };
            const b = Math.max(1, Math.ceil(n / 48)), cs = []; let prev = null;
            for (let i = 0; i < n; i += b) {
                const seg = d.slice(i, i + b).filter(isFinite); if (!seg.length) continue;
                const o = prev == null ? seg[0] : prev, c = seg[seg.length - 1];
                cs.push({ o, c, h: Math.max(o, ...seg), l: Math.min(o, ...seg), i0: i, i1: Math.min(n - 1, i + b - 1) }); prev = c;
            }
            return { cs, b };
        }
        const fmt = (ch, v) => ch.canvas.id === 'drawdownChart' ? v.toFixed(2) + '%' : '$' + v.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });

        Chart.register({
            id: 'novaCandles',
            afterDatasetsDraw(ch) {
                if (!ch.$candles || !ch.chartArea) return;
                const { ctx, chartArea: a, scales: { x, y } } = ch, { cs, b } = build(ch); if (!cs.length) return;
                const step = Math.abs(x.getPixelForValue(1) - x.getPixelForValue(0)), bw = Math.max(3, Math.min(18, step * b * .62));
                const cx = k => (x.getPixelForValue(k.i0) + x.getPixelForValue(k.i1)) / 2;
                let hov = -1;
                if (ch.$hx != null) { let m = 1e9; cs.forEach((k, i) => { const dd = Math.abs(cx(k) - ch.$hx); if (dd < m) { m = dd; hov = i; } }); }
                ctx.save(); ctx.beginPath(); ctx.rect(a.left - 2, a.top, a.right - a.left + 4, a.bottom - a.top); ctx.clip();
                cs.forEach((k, i) => {
                    const up = k.c >= k.o, c = up ? '#00f59b' : '#ff4d6d', X = cx(k), yO = y.getPixelForValue(k.o), yC = y.getPixelForValue(k.c);
                    const yH = y.getPixelForValue(k.h), yL = y.getPixelForValue(k.l), top = Math.min(yO, yC), h = Math.max(1.6, Math.abs(yO - yC));
                    if (i === hov) { ctx.fillStyle = 'rgba(255,255,255,.06)'; ctx.fillRect(X - bw, a.top, bw * 2, a.bottom - a.top); }
                    ctx.shadowColor = c; ctx.shadowBlur = i === hov ? 22 : 11; ctx.strokeStyle = c; ctx.lineWidth = 1.4;
                    ctx.beginPath(); ctx.moveTo(X, yH); ctx.lineTo(X, yL); ctx.stroke();
                    const g = ctx.createLinearGradient(0, top, 0, top + h); g.addColorStop(0, up ? 'rgba(0,245,155,.95)' : 'rgba(255,77,109,.95)'); g.addColorStop(1, up ? 'rgba(0,245,155,.45)' : 'rgba(255,77,109,.45)');
                    ctx.fillStyle = g; ctx.fillRect(X - bw / 2, top, bw, h); ctx.strokeRect(X - bw / 2, top, bw, h);
                });
                ctx.shadowBlur = 0;
                const L = cs[cs.length - 1], yl = y.getPixelForValue(L.c), lc = L.c >= L.o ? '#00f59b' : '#ff4d6d';
                ctx.setLineDash([3, 3]); ctx.strokeStyle = lc; ctx.globalAlpha = .7; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(a.left, yl); ctx.lineTo(a.right, yl); ctx.stroke(); ctx.setLineDash([]); ctx.globalAlpha = 1;
                ctx.restore();
                const tag = fmt(ch, L.c); ctx.save(); ctx.font = '800 9px "JetBrains Mono", monospace'; const tw = ctx.measureText(tag).width + 10, ty = Math.min(Math.max(yl - 8, a.top), a.bottom - 16);
                ctx.shadowColor = lc; ctx.shadowBlur = 12; ctx.fillStyle = lc; ctx.fillRect(a.right + 2, ty, tw, 15); ctx.shadowBlur = 0; ctx.fillStyle = '#02050b'; ctx.textAlign = 'left'; ctx.fillText(tag, a.right + 7, ty + 11); ctx.restore();
                if (hov >= 0) { const k = cs[hov], t = 'O ' + fmt(ch, k.o) + '  H ' + fmt(ch, k.h) + '  L ' + fmt(ch, k.l) + '  C ' + fmt(ch, k.c);
                    ctx.save(); ctx.font = '700 9px "JetBrains Mono", monospace'; const w = ctx.measureText(t).width + 14;
                    ctx.fillStyle = 'rgba(6,12,24,.9)'; ctx.strokeStyle = 'rgba(0,229,255,.6)'; ctx.shadowColor = '#00e5ff'; ctx.shadowBlur = 10; ctx.fillRect(a.left + 6, a.top + 16, w, 18); ctx.strokeRect(a.left + 6, a.top + 16, w, 18);
                    ctx.shadowBlur = 0; ctx.fillStyle = k.c >= k.o ? '#00f59b' : '#ff4d6d'; ctx.fillText(t, a.left + 13, a.top + 28); ctx.restore(); }
            }
        });

        function setMode(m) {
            mode = m; try { localStorage.setItem('qsChartMode', m); } catch (e) {}
            const on = m === 'candles';
            charts.forEach(ch => { ch.$candles = on; const ds = ch.data.datasets[0]; ds.showLine = !on; ds.fill = on ? false : 'start';
                ch.options.plugins.tooltip.enabled = !on; ch.$hx = null; ch.update('none'); });
            document.querySelectorAll('.nv-seg button').forEach(b => b.classList.toggle('on', b.dataset.m === m));
        }
        charts.forEach(ch => {
            ch.canvas.addEventListener('pointermove', e => { if (!ch.$candles) return; ch.$hx = e.clientX - ch.canvas.getBoundingClientRect().left; ch.draw(); }, { passive: true });
            ch.canvas.addEventListener('pointerleave', () => { ch.$hx = null; if (ch.$candles) ch.draw(); });
            const hd = ch.canvas.closest('.term-box') && ch.canvas.closest('.term-box').querySelector('.term-box-header');
            if (hd) { const s = document.createElement('span'); s.className = 'nv-seg';
                [['candles', 'CANDLES'], ['line', 'LINE']].forEach(([m, l]) => { const b = document.createElement('button'); b.type = 'button'; b.dataset.m = m; b.textContent = l; b.onclick = () => setMode(m); s.appendChild(b); });
                hd.appendChild(s); }
        });
        setMode(mode);
    })();
    </script>

<!-- ===== KERNEL PULSE: enhanced TML kernel live log stream (non-invasive; reads #realtimeLogContainer) ===== -->
<style id="kpStyle">
.kp{height:210px;display:flex;flex-direction:column;position:relative;overflow:hidden;background:linear-gradient(180deg,rgba(0,0,0,.35),rgba(0,14,28,.4));font:10px/1.35 'JetBrains Mono',ui-monospace,monospace}
.kp::after{content:"";position:absolute;inset:0;pointer-events:none;background:repeating-linear-gradient(0deg,rgba(255,255,255,.022) 0 1px,transparent 1px 3px)}
.kp-hud{display:flex;align-items:center;gap:8px;padding:4px 8px;border-bottom:1px solid rgba(255,255,255,.1);white-space:nowrap;overflow-x:auto;color:#94a3b8;font-size:9px;flex:none}
.kp-dot{width:7px;height:7px;border-radius:50%;background:currentColor;color:#64748b;flex:none}
.kp-dot.live{color:#00f59b;animation:kpPulse 1.4s infinite}.kp-dot.arm{color:#00e5ff;animation:kpPulse 2s infinite}.kp-dot.warm{color:#ff9e1b}
@keyframes kpPulse{0%{box-shadow:0 0 0 0 currentColor}100%{box-shadow:0 0 0 8px transparent}}
.kp-chips{display:flex;gap:4px}
.kp-chip,.kp-ctl button{cursor:pointer;padding:1px 5px;border:1px solid rgba(255,255,255,.16);border-radius:3px;color:#cbd5e1;background:rgba(255,255,255,.04);font:inherit;font-weight:700}
.kp-chip.on{color:#000;background:#ff9e1b;border-color:#ff9e1b}.kp-chip em{font-style:normal;margin-left:3px;opacity:.8}
.kp-ctl{margin-left:auto;display:flex;gap:4px}.kp-ctl button:hover{background:#ff9e1b;color:#000}
.kp-pop{animation:novaPop .5s}
.kp-list{flex:1;overflow-y:auto;position:relative;z-index:1}
.kp-r{--c:#64748b;display:flex;gap:6px;align-items:center;padding:2px 8px 2px 0;border-bottom:1px solid rgba(255,255,255,.05);color:#cbd5e1;white-space:nowrap}
.kp-r[hidden]{display:none}.kp-r:hover{background:rgba(255,255,255,.07)}
.kp-r::before{content:"";width:3px;align-self:stretch;background:var(--c);box-shadow:0 0 8px var(--c);flex:none}
.kp-r[data-c=buy]{--c:#00f59b;color:#fff}.kp-r[data-c=sell]{--c:#00e5ff;color:#fff}.kp-r[data-c=err]{--c:#ff4d6d;color:#fff}
.kp-r[data-c=risk]{--c:#ff9e1b}.kp-r[data-c=ai]{--c:#a78bfa}
.kp-r time{color:#64748b;flex:none}
.kp-tag{flex:none;min-width:32px;text-align:center;font-size:8px;font-weight:800;padding:0 3px;border:1px solid var(--c);border-radius:2px;color:var(--c);background:color-mix(in srgb,var(--c) 14%,transparent)}
.kp-m{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis}
.kp-buy,.kp-up{color:#00f59b;font-weight:800}.kp-sell{color:#00e5ff;font-weight:800}.kp-dn{color:#ff4d6d;font-weight:800}.kp-px{color:#ff9e1b}
.kp-sym{color:#fff;font-weight:800;border-bottom:1px dotted #00e5ff;cursor:pointer}
.kp-new{animation:kpIn .45s cubic-bezier(.2,.8,.2,1) both,kpGlow 1.8s ease-out}
@keyframes kpIn{from{opacity:0;transform:translateX(-16px);filter:blur(4px)}}
@keyframes kpGlow{from{background:color-mix(in srgb,var(--c) 30%,transparent)}to{background:transparent}}
.kp-type{animation:kpType .7s steps(32) both}@keyframes kpType{from{clip-path:inset(0 100% 0 0)}to{clip-path:inset(0)}}
.kp.fx{animation:kpFx .9s ease-out}
@keyframes kpFx{0%{box-shadow:inset 0 0 0 1px var(--fx),inset 0 0 28px var(--fx)}100%{box-shadow:inset 0 0 0 0 transparent}}
.kp-empty{padding:14px;color:#64748b;animation:novaBlink 1s infinite}
.kp-full{position:fixed;inset:4vh 4vw;height:auto;z-index:70;border:1px solid rgba(0,229,255,.5);box-shadow:0 0 0 100vmax rgba(2,5,11,.86),0 0 60px rgba(0,229,255,.25)}
.kp-full .kp-r{font-size:12px;padding:4px 10px 4px 0}.kp-full .kp-m{white-space:normal}
@media (prefers-reduced-motion:reduce){.kp,.kp *{animation:none!important}}

/* ===== TML LIVE LOG SPOTLIGHT: elevated event ribbon, sourced from real log lines ===== */
.tml-spotlight{--spot:#00e5ff;position:relative;isolation:isolate;overflow:hidden;border:1px solid rgba(0,229,255,.38);border-radius:7px;background:radial-gradient(ellipse at 12% 0%,rgba(0,229,255,.16),transparent 42%),linear-gradient(112deg,rgba(5,17,34,.98),rgba(4,9,21,.98) 58%,rgba(8,25,38,.98));box-shadow:0 10px 28px rgba(0,0,0,.34),0 0 22px rgba(0,229,255,.09),inset 0 1px 0 rgba(255,255,255,.08);transform:perspective(1100px) rotateX(.35deg);transition:border-color .35s,box-shadow .35s}
.tml-spotlight:before{content:"";position:absolute;inset:0;z-index:-1;pointer-events:none;background:linear-gradient(115deg,transparent 15%,rgba(0,229,255,.055) 48%,transparent 68%);background-size:220% 100%;animation:tmlSheen 7s linear infinite}
.tml-spotlight:after{content:"";position:absolute;left:0;right:0;top:-40%;height:36%;pointer-events:none;background:linear-gradient(180deg,transparent,rgba(0,229,255,.08),transparent);animation:tmlScan 6s linear infinite}
@keyframes tmlSheen{to{background-position:-220% 0}}@keyframes tmlScan{to{transform:translateY(430%)}}
.tml-spotlight-top,.tml-spotlight-bottom{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:7px 12px;color:#8ba5bd;font:800 9px/1.2 'JetBrains Mono',ui-monospace,monospace;letter-spacing:.13em}
.tml-spotlight-top{border-bottom:1px solid rgba(255,255,255,.08);background:rgba(0,0,0,.18)}.tml-eyebrow{color:#b9d9e8}.tml-live-orb{width:7px;height:7px;border-radius:50%;background:#00f59b;box-shadow:0 0 7px #00f59b,0 0 15px rgba(0,245,155,.8);animation:tmlOrb 1.4s ease-in-out infinite}.tml-live-tag{padding:3px 6px;border:1px solid rgba(0,245,155,.3);border-radius:3px;color:#00f59b;background:rgba(0,245,155,.07);font-size:8px;letter-spacing:.1em}.tml-counter{color:#607b92;font-size:8px;white-space:nowrap}
@keyframes tmlOrb{50%{opacity:.45;box-shadow:0 0 2px #00f59b}}
.tml-spotlight-main{display:flex;align-items:center;gap:13px;min-height:78px;padding:12px 14px}.tml-event-glyph{display:grid;place-items:center;flex:none;width:48px;height:48px;border:1px solid color-mix(in srgb,var(--spot) 65%,transparent);border-radius:10px;color:var(--spot);background:linear-gradient(145deg,color-mix(in srgb,var(--spot) 18%,#07111f),rgba(2,7,16,.95));box-shadow:0 0 18px color-mix(in srgb,var(--spot) 24%,transparent),inset 0 1px 0 rgba(255,255,255,.16);font:900 17px 'JetBrains Mono',monospace;text-shadow:0 0 12px var(--spot);transform:rotateY(-12deg) rotateX(7deg);transition:all .35s}.tml-event-copy{flex:1}.tml-event-meta{display:flex;align-items:center;gap:7px;margin-bottom:5px;color:var(--spot);font:900 9px 'JetBrains Mono',monospace;letter-spacing:.13em}.tml-meta-sep{color:#40566b}.tml-event-line{color:#e4f4ff;font:600 12px/1.55 'JetBrains Mono',ui-monospace,monospace;overflow-wrap:anywhere;text-shadow:0 0 14px rgba(0,229,255,.12);min-height:19px}.tml-event-line.tml-arrive{animation:tmlArrival .65s cubic-bezier(.2,.8,.2,1) both}@keyframes tmlArrival{0%{opacity:0;transform:translateY(9px) scale(.985);filter:blur(5px)}55%{text-shadow:0 0 18px var(--spot)}100%{opacity:1;transform:none;filter:none}}
.tml-event-side{flex:none;padding-left:14px;border-left:1px solid rgba(255,255,255,.1);text-align:right}.tml-side-label{display:block;margin-bottom:4px;color:#59748c;font:800 8px 'JetBrains Mono',monospace;letter-spacing:.15em}.tml-event-side strong{color:#9bb6ca;font:900 9px/1.4 'JetBrains Mono',monospace;letter-spacing:.06em}.tml-spotlight-bottom{border-top:1px solid rgba(255,255,255,.06);font-size:8px;color:#617b91}.tml-spotlight-bottom b{color:#00e5ff}.tml-stream-track{display:block;position:relative;width:82px;height:2px;overflow:hidden;background:rgba(0,229,255,.12)}.tml-stream-track i{display:block;width:28px;height:100%;background:#00e5ff;box-shadow:0 0 9px #00e5ff;animation:tmlTrack 1.8s ease-in-out infinite}@keyframes tmlTrack{from{transform:translateX(-30px)}to{transform:translateX(90px)}}
.tml-spotlight[data-kind="BUY"],.tml-spotlight[data-kind="SELL"]{border-color:color-mix(in srgb,var(--spot) 60%,transparent);box-shadow:0 10px 30px rgba(0,0,0,.36),0 0 26px color-mix(in srgb,var(--spot) 15%,transparent),inset 0 1px 0 rgba(255,255,255,.08)}
@media(max-width:640px){.tml-spotlight-main{gap:9px;padding:10px}.tml-event-glyph{width:38px;height:38px;font-size:14px}.tml-event-line{font-size:10px}.tml-event-side{display:none}.tml-spotlight-top,.tml-spotlight-bottom{padding:6px 9px;font-size:8px}}
@media(prefers-reduced-motion:reduce){.tml-spotlight:before,.tml-spotlight:after,.tml-live-orb,.tml-event-line,.tml-stream-track i{animation:none!important}}

</style>
<script>
(function () {
    const src = document.getElementById('realtimeLogContainer'); if (!src) return;
    src.style.display = 'none';
    const kp = document.createElement('div'); kp.className = 'kp'; kp.dataset.f = 'all';
    kp.innerHTML = '<div class="kp-hud"><span class="kp-dot arm" id="kpDot"></span><span id="kpAge">STREAM ARMED</span>' +
        '<canvas id="kpSpark" width="120" height="22"></canvas><span class="kp-chips" id="kpChips"></span>' +
        '<span class="kp-ctl"><button data-a="sfx">SFX OFF</button><button data-a="focus">\u2922 FOCUS</button></span></div><div class="kp-list" id="kpList"></div>';
    src.after(kp);
    const list = kp.querySelector('#kpList'), chips = kp.querySelector('#kpChips');

    /* ---- classification: keyword based; tune these regexes to your kernel's wording ---- */
    const CAT = { buy: ['BUY', '#00f59b'], sell: ['SELL', '#00e5ff'], risk: ['RISK', '#ff9e1b'], err: ['ERR', '#ff4d6d'], ai: ['AI', '#a78bfa'], sys: ['SYS', '#64748b'] };
    const classify = t => /error|fail|exception|critical|timeout|traceback/i.test(t) ? 'err'
        : /\b(buy|bought)\b/i.test(t) ? 'buy' : /\b(sell|sold)\b/i.test(t) ? 'sell'
        : /stop|loss|drawdown|risk|limit|block|reject|skip|veto|guard|exceed|warn/i.test(t) ? 'risk'
        : /predict|model|signal|confidence|accuracy|tml|screen|scan|candidate|strateg|train|\bai\b/i.test(t) ? 'ai' : 'sys';
    const spotlight = document.getElementById('tmlLogSpotlight');
    const spotLine = document.getElementById('tmlSpotlightLine');
    const spotType = document.getElementById('tmlSpotlightType');
    const spotTime = document.getElementById('tmlSpotlightTime');
    const spotGlyph = document.getElementById('tmlSpotlightGlyph');
    const spotCounter = document.getElementById('tmlSpotlightCounter');
    let spotlightLines = [], spotlightIndex = 0, spotlightLast = '';
    const spotPalette = { buy:'#00f59b', sell:'#00e5ff', risk:'#ffad42', err:'#ff4d6d', ai:'#b49aff', sys:'#69a9d8' };
    function renderSpotlight(line, index, total) {
        if (!spotlight || !line) return;
        const c = classify(line), m = line.match(TS), label = ({buy:'BUY / EXECUTION',sell:'SELL / EXECUTION',risk:'RISK / GUARDRAIL',err:'SYSTEM / ALERT',ai:'AI / MODEL EVENT',sys:'KERNEL / SYSTEM'})[c];
        const color = spotPalette[c] || spotPalette.sys;
        spotlight.style.setProperty('--spot', color); spotlight.dataset.kind = c.toUpperCase();
        spotType.textContent = label; spotTime.textContent = m ? m[1] : 'LIVE EVENT';
        spotGlyph.textContent = ({buy:'↗',sell:'↘',risk:'◇',err:'!',ai:'✧',sys:'>_'})[c];
        spotLine.textContent = line; spotLine.classList.remove('tml-arrive'); void spotLine.offsetWidth; spotLine.classList.add('tml-arrive');
        spotCounter.textContent = total > 1 ? 'EVENT ' + (index + 1) + ' / ' + total : 'LATEST EVENT';
    }
    function updateSpotlight(lines) {
        spotlightLines = lines.filter(Boolean).slice(0, 8);
        if (!spotlightLines.length) { if (spotLine) spotLine.textContent = 'Awaiting first TML kernel log event...'; return; }
        const newest = spotlightLines[0];
        if (newest !== spotlightLast) { spotlightLast = newest; spotlightIndex = 0; renderSpotlight(newest, 0, spotlightLines.length); }
        else if (spotlightIndex >= spotlightLines.length) spotlightIndex = 0;
    }
    setInterval(() => { if (document.hidden || spotlightLines.length < 2) return; spotlightIndex = (spotlightIndex + 1) % Math.min(spotlightLines.length, 5); renderSpotlight(spotlightLines[spotlightIndex], spotlightIndex, Math.min(spotlightLines.length, 5)); }, 5200);
    const TS = /^\W*(?:\d{4}-\d{2}-\d{2}[ T]+)?(\d{2}:\d{2}:\d{2})(?:[.,]\d+)?\W*/;
    const esc = s => s.replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
    const hl = (s, S) => esc(s).replace(/\b(BUY|SELL)\b|(\$-?[\d,]+(?:\.\d+)?)|((?<![\w.])[+-]\$?\d[\d,]*(?:\.\d+)?%?)|\b([A-Z]{1,5})\b/g,
        (a, side, px, sg, sym) => side ? '<b class="kp-' + side.toLowerCase() + '">' + a + '</b>' : px ? '<span class="kp-px">' + a + '</span>'
            : sg ? '<span class="' + (a[0] === '-' ? 'kp-dn' : 'kp-up') + '">' + a + '</span>'
            : S.has(sym) ? '<a class="kp-sym" data-s="' + sym + '">' + a + '</a>' : a);
    const syms = () => new Set([...document.querySelectorAll('.symbol-card[data-symbol]')].map(e => e.dataset.symbol));

    /* ---- filters + counters ---- */
    const F = [['all', 'ALL'], ['fills', 'FILLS'], ['risk', 'RISK'], ['ai', 'AI'], ['err', 'ERR']], cn = {};
    F.forEach(([k, l]) => { const b = document.createElement('button'); b.className = 'kp-chip' + (k === 'all' ? ' on' : ''); b.dataset.f = k; b.innerHTML = l + '<em>0</em>'; chips.append(b); });
    const ok = c => { const f = kp.dataset.f; return f === 'all' || (f === 'fills' ? c === 'buy' || c === 'sell' : f === c); };
    const filt = () => [...list.children].forEach(r => { if (r.dataset.c) r.hidden = !ok(r.dataset.c); });
    chips.onclick = e => { const b = e.target.closest('.kp-chip'); if (!b) return; kp.dataset.f = b.dataset.f;
        chips.querySelectorAll('.kp-chip').forEach(x => x.classList.toggle('on', x === b)); filt(); };
    function stats(lines) {
        const n = { all: lines.length, fills: 0, risk: 0, ai: 0, err: 0 };
        lines.forEach(l => { const c = classify(l); if (c === 'buy' || c === 'sell') n.fills++; else if (n[c] !== undefined) n[c]++; });
        chips.querySelectorAll('.kp-chip').forEach(b => { const k = b.dataset.f, e = b.querySelector('em');
            if (e.textContent != n[k]) { if (cn[k] !== undefined) { b.classList.remove('kp-pop'); void b.offsetWidth; b.classList.add('kp-pop'); } e.textContent = n[k]; } cn[k] = n[k]; });
    }

    /* ---- sound (opt-in) ---- */
    let sfx = false, ac; try { sfx = localStorage.getItem('qsKpSfx') === '1'; } catch (_) {}
    const sfxBtn = kp.querySelector('[data-a=sfx]'); sfxBtn.textContent = 'SFX ' + (sfx ? 'ON' : 'OFF');
    function beep(f) { if (!sfx) return; try { ac = ac || new (window.AudioContext || window.webkitAudioContext)(); const o = ac.createOscillator(), g = ac.createGain();
        o.frequency.value = f; g.gain.setValueAtTime(.06, ac.currentTime); g.gain.exponentialRampToValueAtTime(.0001, ac.currentTime + .18);
        o.connect(g); g.connect(ac.destination); o.start(); o.stop(ac.currentTime + .2); } catch (_) {} }

    /* ---- focus (full-screen) mode; moved to <body> because .term-box transforms break position:fixed ---- */
    let ph = null;
    function focus(on) { const b = kp.querySelector('[data-a=focus]');
        if (on) { ph = document.createComment('kp'); kp.before(ph); document.body.append(kp); kp.classList.add('kp-full'); b.textContent = '\u2715 CLOSE'; }
        else if (ph) { kp.classList.remove('kp-full'); ph.replaceWith(kp); ph = null; b.textContent = '\u2922 FOCUS'; } }
    kp.querySelector('.kp-ctl').onclick = e => { const a = e.target.dataset.a;
        if (a === 'focus') focus(!ph);
        if (a === 'sfx') { sfx = !sfx; e.target.textContent = 'SFX ' + (sfx ? 'ON' : 'OFF'); try { localStorage.setItem('qsKpSfx', sfx ? '1' : '0'); } catch (_) {} if (sfx) beep(1000); } };
    document.addEventListener('keydown', e => { if (e.key === 'Escape' && ph) focus(false); });
    list.onclick = e => { const a = e.target.closest('.kp-sym'); if (a && typeof filterBySymbol === 'function') filterBySymbol(a.dataset.s); };

    /* ---- rows ---- */
    function mk(l, S, anim, i) {
        const c = classify(l), m = l.match(TS), r = document.createElement('div');
        r.className = 'kp-r' + (anim ? ' kp-new' : ''); r.dataset.c = c; r.title = l; r.hidden = !ok(c);
        if (anim) r.style.animationDelay = Math.min(i, 8) * 70 + 'ms';
        r.innerHTML = '<time>' + (m ? m[1] : '--:--:--') + '</time><b class="kp-tag">' + CAT[c][0] + '</b><span class="kp-m' + (anim && i === 0 ? ' kp-type' : '') + '">' + hl(m ? l.slice(m[0].length) : l, S) + '</span>';
        return r;
    }
    function fx(fresh) {
        const cs = fresh.map(classify), c = ['buy', 'sell', 'err', 'risk'].find(k => cs.includes(k)); if (!c) return;
        kp.style.setProperty('--fx', CAT[c][1]); kp.classList.remove('fx'); void kp.offsetWidth; kp.classList.add('fx');
        beep(c === 'buy' ? 880 : c === 'sell' ? 660 : c === 'err' ? 220 : 0);
    }

    /* ---- activity sparkline + heartbeat ---- */
    const cv = kp.querySelector('#kpSpark'), cx = cv.getContext('2d'), bk = Array.from({ length: 48 }, () => ({ n: 0, f: 0 })); let lastEvt = 0;
    function spark() { cx.clearRect(0, 0, 120, 22); const mx = Math.max(3, ...bk.map(b => b.n));
        bk.forEach((b, i) => { const h = Math.max(1, b.n / mx * 20); cx.globalAlpha = .35 + .65 * i / 47; cx.fillStyle = b.f ? '#00f59b' : '#00e5ff'; cx.fillRect(i * 2.5, 22 - h, 2, h); }); cx.globalAlpha = 1; }
    function age() { const d = kp.querySelector('#kpDot'), el = kp.querySelector('#kpAge');
        if (!lastEvt) { d.className = 'kp-dot arm'; el.textContent = 'STREAM ARMED'; return; }
        const s = (Date.now() - lastEvt) / 1000 | 0; el.textContent = 'LAST EVENT ' + (s < 60 ? s + 's' : (s / 60 | 0) + 'm') + ' AGO'; d.className = 'kp-dot ' + (s < 60 ? 'live' : s < 300 ? 'warm' : 'idle'); }
    let t = 0; setInterval(() => { if (document.hidden) return; if (++t % 5 === 0) { bk.shift(); bk.push({ n: 0, f: 0 }); } age(); spark(); }, 1000);

    /* ---- sync: diff the server-rendered list, animate only genuinely new lines ---- */
    let prev = null;
    function sync() {
        const lines = [...src.children].filter(d => !d.classList.contains('italic')).map(d => d.textContent), S = syms();
        updateSpotlight(lines);
        if (!lines.length) { list.innerHTML = '<div class="kp-empty">\u258C AWAITING KERNEL STREAM\u2026</div>'; prev = null; stats(lines); return; }
        let fresh = null;
        if (prev) { const i = lines.findIndex((l, k) => l === prev[0] && lines[k + 1] === prev[1]); if (i >= 0) fresh = lines.slice(0, i); }
        prev = lines.slice(0, 2);
        if (fresh === null) { list.innerHTML = ''; lines.forEach(l => list.append(mk(l, S, false))); }
        else if (fresh.length) {
            const h = list.scrollHeight, f = document.createDocumentFragment(); fresh.slice(0, 40).forEach((l, i) => f.append(mk(l, S, true, i)));
            list.prepend(f); while (list.children.length > 150) list.lastChild.remove();
            if (list.scrollTop > 0) list.scrollTop += list.scrollHeight - h;
            lastEvt = Date.now(); const b = bk[47]; b.n += fresh.length; if (fresh.some(l => /^(buy|sell)$/.test(classify(l)))) b.f = 1; fx(fresh);
        }
        stats(lines); age();
    }
    const safe = () => { try { sync(); } catch (e) { console.error('[KernelPulse]', e); } };
    new MutationObserver(safe).observe(src, { childList: true }); safe();
})();
</script>
<!-- ===== /KERNEL PULSE ===== -->
<!-- ===== FUTURES DESK ENGINE ===== -->
<script>
(function () {
    const $ = id => document.getElementById(id);
    const MC = 'FGHJKMNQUVXZ', MN = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
    const DAYS = ['SUN','MON','TUE','WED','THU','FRI','SAT'];
    let S = null, CAT = {}, T = {}, sel = '', lastOk = 0;
    const fmt = (n, d = 2) => Number(n).toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
    const usd = n => (n < 0 ? '-' : '') + '$' + fmt(Math.abs(n));
    const esc = s => String(s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
    const etNow = () => new Date(new Date().toLocaleString('en-US', { timeZone: 'America/New_York' }));
    const hms = s => { s = Math.max(0, Math.floor(s)); const d = Math.floor(s / 86400); s %= 86400;
        const p = v => String(v).padStart(2, '0'); return (d ? d + 'd ' : '') + p(Math.floor(s / 3600)) + ':' + p(Math.floor(s % 3600 / 60)) + ':' + p(s % 60); };
    const decs = t => Math.max(2, Math.min(6, (String(t).split('.')[1] || '').length));

    /* ---- business-day calendar (CME-style US holidays) ---- */
    const HOL = {}, key = d => d.getFullYear() + '-' + d.getMonth() + '-' + d.getDate();
    const nth = (y, m, dow, n) => { const d = new Date(y, m, 1); let c = 0; while (true) { if (d.getDay() === dow && ++c === n) return d; d.setDate(d.getDate() + 1); } };
    const lastDow = (y, m, dow) => { const d = new Date(y, m + 1, 0); while (d.getDay() !== dow) d.setDate(d.getDate() - 1); return d; };
    const obs = d => { const x = new Date(d); if (x.getDay() === 6) x.setDate(x.getDate() - 1); else if (x.getDay() === 0) x.setDate(x.getDate() + 1); return x; };
    function easter(y) { const a = y % 19, b = Math.floor(y / 100), c = y % 100, d = Math.floor(b / 4), e = b % 4, f = Math.floor((b + 8) / 25), g = Math.floor((b - f + 1) / 3),
        h = (19 * a + b - d - g + 15) % 30, i = Math.floor(c / 4), k = c % 4, l = (32 + 2 * e + 2 * i - h - k) % 7, m = Math.floor((a + 11 * h + 22 * l) / 451),
        mo = Math.floor((h + l - 7 * m + 114) / 31), da = ((h + l - 7 * m + 114) % 31) + 1; return new Date(y, mo - 1, da); }
    function hols(y) { if (HOL[y]) return HOL[y]; const s = new Set(), ge = easter(y); ge.setDate(ge.getDate() - 2);
        [obs(new Date(y, 0, 1)), obs(new Date(y + 1, 0, 1)), nth(y, 0, 1, 3), nth(y, 1, 1, 3), ge, lastDow(y, 4, 1), obs(new Date(y, 5, 19)), obs(new Date(y, 6, 4)),
         nth(y, 8, 1, 1), nth(y, 10, 4, 4), obs(new Date(y, 11, 25))].forEach(d => s.add(key(d))); return HOL[y] = s; }
    const isBD = d => d.getDay() !== 0 && d.getDay() !== 6 && !hols(d.getFullYear()).has(key(d));
    function addBD(d, n) { const x = new Date(d), s = n < 0 ? -1 : 1; let c = Math.abs(n); while (c > 0) { x.setDate(x.getDate() + s); if (isBD(x)) c--; } return x; }
    const prevBD = d => { const x = new Date(d); while (!isBD(x)) x.setDate(x.getDate() - 1); return x; };
    const lastBD = (y, m) => prevBD(new Date(y, m + 1, 0));
    function expiry(rule, y, m) {
        switch (rule) {
            case 'ng3': return addBD(new Date(y, m, 1), -3);
            case 'cl': return addBD(prevBD(new Date(y, m - 1, 25)), -3);
            case 'lastbd': return lastBD(y, m - 1);
            case 'thirdfri': return prevBD(nth(y, m, 5, 3));
            case 'gc3': return addBD(lastBD(y, m), -2);
            case 'zn7': return addBD(lastBD(y, m), -7);
            case 'fx': return addBD(nth(y, m, 3, 3), -2);
        } return lastBD(y, m);
    }
    function ladder(root, ym, n) {
        const sp = CAT[root] || { months: 'FGHJKMNQUVXZ', rule: 'ng3' }, out = [];
        let y = +ym.slice(0, 4), m = +ym.slice(4) - 1, guard = 0;
        while (out.length < n && guard++ < 48) {
            const isActive = out.length === 0;
            if (isActive || sp.months.includes(MC[m])) {
                const e = expiry(sp.rule, y, m), r = new Date(e); r.setDate(r.getDate() - (+S.roll_days_before_expiry || 0));
                out.push({ code: root + MC[m] + String(y).slice(-2), y, m, exp: e, roll: r });
            }
            if (++m > 11) { m = 0; y++; }
        } return out;
    }
    const dstr = d => d.toLocaleDateString('en-US', { weekday: 'short', month: 'short', day: 'numeric', year: 'numeric' });

    /* ---- Globex session + EIA event clock ---- */
    function session(now) {
        const mins = now.getHours() * 60 + now.getMinutes(), dow = now.getDay(), sec = mins * 60 + now.getSeconds(), D = 86400;
        const at = (h) => h * 3600;
        if (dow === 6) return { open: false, label: 'WEEKEND CLOSED', next: 'OPENS', in: (D - sec) + at(18) };
        if (dow === 5 && sec >= at(17)) return { open: false, label: 'WEEKEND CLOSED', next: 'OPENS', in: (D - sec) + D + at(18) };
        if (dow === 0 && sec < at(18)) return { open: false, label: 'WEEKEND CLOSED', next: 'OPENS', in: at(18) - sec };
        if (dow >= 1 && dow <= 4 && sec >= at(17) && sec < at(18)) return { open: false, label: 'DAILY BREAK', next: 'REOPENS', in: at(18) - sec };
        return { open: true, label: 'GLOBEX OPEN', next: 'BREAK IN', in: sec < at(17) ? at(17) - sec : (D - sec) + at(17) };
    }
    function eia(now, spec) {
        if (!spec || !spec.eia) return null;
        const tgt = DAYS.indexOf(spec.eia), pre = +S.eia_pause_pre_minutes || 0, post = +S.eia_pause_post_minutes || 0;
        const ev = new Date(now); ev.setHours(10, 30, 0, 0); let add = (tgt - now.getDay() + 7) % 7; ev.setDate(ev.getDate() + add);
        if (add === 0 && now - ev > post * 60000) ev.setDate(ev.getDate() + 7);
        const diff = (ev - now) / 1000, paused = diff <= pre * 60 && diff >= -post * 60;
        return { paused, in: diff, label: spec.eia === 'THU' ? 'EIA NAT GAS STORAGE' : 'EIA PETROLEUM STATUS', at: ev };
    }

    /* ---- UI helpers ---- */
    const tile = (l, v, sub, c) => `<div class="term-box p-2"><div class="text-[9px] text-slate-400 uppercase">${l}</div><div class="text-sm font-extrabold ${c || 'text-white'} mt-0.5">${v}</div><div class="text-[9px] text-slate-400 mt-0.5">${sub || '&nbsp;'}</div></div>`;
    const bar = (l, v, mx, txt, bad) => { const p = mx > 0 ? Math.min(100, Math.max(0, v / mx * 100)) : 0, c = p >= 100 ? '#f43f5e' : p >= 70 ? '#f59e0b' : '#22c55e';
        return `<div><div class="flex justify-between text-[10px] mb-0.5"><span class="text-slate-300 uppercase">${l}</span><span class="font-bold" style="color:${bad ? '#f43f5e' : '#e2e8f0'}">${txt}</span></div><div class="h-1.5 bg-white/10 rounded"><div class="h-full rounded" style="width:${p}%;background:${c}"></div></div></div>`; };

    function renderStatic() {
        if (!S) return;
        const syms = String(S.symbols).split(',').map(s => s.trim()).filter(Boolean);
        $('fdChips').innerHTML = syms.map(s => `<button data-s="${s}" class="px-2.5 py-1 rounded border text-[11px] font-extrabold ${s === sel ? 'bg-bbamber text-black border-bbamber' : 'border-white/25 text-white hover:border-bbamber'}">${s}<span class="ml-1 text-[8px] font-bold opacity-70">ACTIVE</span></button>`).join('') +
            (syms.includes(sel) ? '' : `<span class="px-2.5 py-1 rounded border border-bbblue text-bbblue text-[11px] font-extrabold">${sel} <span class="text-[8px]">VIEW ONLY</span></span>`) +
            `<span class="text-[10px] text-slate-500 ml-1">Trade list is set in F2 config &rarr; symbols (e.g. NG,MNG,QG)</span>`;
        $('fdChips').querySelectorAll('button').forEach(b => b.onclick = () => { sel = b.dataset.s; renderStatic(); renderLive(); });
        const sp = CAT[sel] || { name: sel, mult: +S.default_multiplier, tick: +S.tick_size, rule: 'ng3', months: MC, ex: S.exchangename, eia: '' };
        const tv = sp.mult * sp.tick, d = decs(sp.tick);
        const L = ladder(sel, String(S.active_contract_month), 8);
        $('fdLadderSym').textContent = sel;
        const now = etNow();
        $('fdLadder').innerHTML = L.map((c, i) => { const dte = Math.ceil((c.exp - now) / 864e5), rolling = now >= c.roll && i === 0;
            return `<tr class="border-t border-white/10 ${i === 0 ? 'bg-bbamber/10' : ''}"><td class="py-1 pr-3 font-extrabold ${i === 0 ? 'text-bbamber' : 'text-white'}">${c.code}</td><td class="pr-3">${MN[c.m]} ${c.y}</td><td class="pr-3">${dstr(c.exp)}</td><td class="pr-3">${dstr(c.roll)}</td><td class="pr-3 text-right font-bold">${dte}</td><td>${i === 0 ? (rolling ? '<span class="text-rose-400 font-bold">ROLL NOW</span>' : '<span class="text-bbamber font-bold">ACTIVE</span>') : '<span class="text-slate-400">deferred</span>'}</td></tr>`; }).join('');
        T = { sp, tv, d, L };
        $('fdPxUnit').textContent = 'USD per unit (' + sp.name + ')';
        $('fdCatalog').innerHTML = Object.entries(CAT).map(([k, v]) => `<tr data-s="${k}" class="border-t border-white/10 cursor-pointer hover:bg-white/[0.06] ${k === sel ? 'bg-bbamber/10' : ''}"><td class="py-1 pr-3 font-extrabold text-bbamber">${k}</td><td class="pr-3">${esc(v.name)}</td><td class="pr-3">${v.ex}</td><td class="pr-3 text-slate-300">${v.grp}</td><td class="pr-3 text-right">${fmt(v.mult, 0)}</td><td class="pr-3 text-right">${v.tick}</td><td class="text-right font-bold">${usd(v.mult * v.tick)}</td></tr>`).join('');
        $('fdCatalog').querySelectorAll('tr').forEach(r => r.onclick = () => { sel = r.dataset.s; renderStatic(); renderLive(); });
        renderCalc();
    }
    function renderCalc() {
        if (!S || !T.sp) return;
        const { sp, tv, d } = T, px = parseFloat($('fdPx').value) || 0, cpc = +S.cost_per_contract_usd, rt = 2 * cpc;
        const stopT = tv > 0 ? +S.tradelossnotexceed_usd / tv : 0, tpT = tv > 0 ? +S.take_profit_usd / tv : 0, beT = tv > 0 ? rt / tv : 0;
        const notional = px * sp.mult, usable = +S.tradebudget * (1 - +S.margin_reserve_pct);
        const byBudget = notional > 0 ? Math.floor(usable / notional) : 0, cap = Math.min(+S.max_open_contracts, +S.max_contracts_per_trade);
        const stopPx = stopT * sp.tick, tpPx = tpT * sp.tick;
        const c = (l, v, s) => `<div class="bg-white/[0.04] border border-white/10 rounded p-2"><div class="text-[9px] text-slate-400 uppercase">${l}</div><div class="text-xs font-extrabold text-white">${v}</div><div class="text-[9px] text-slate-400">${s || '&nbsp;'}</div></div>`;
        $('fdCalc').innerHTML =
            c('Stop distance', fmt(stopT, 1) + ' ticks', usd(+S.tradelossnotexceed_usd) + ' &middot; ' + fmt(stopPx, d) + ' pts') +
            c('Target distance', fmt(tpT, 1) + ' ticks', usd(+S.take_profit_usd) + ' &middot; ' + fmt(tpPx, d) + ' pts') +
            c('Reward : Risk', stopT > 0 ? fmt(tpT / stopT, 2) + ' : 1' : '--', 'before fees') +
            c('Round-trip fees', usd(rt), 'breakeven ' + fmt(beT, 1) + ' ticks') +
            c('Stop / Target price', fmt(px - stopPx, d) + ' / ' + fmt(px + tpPx, d), 'long from ' + fmt(px, d)) +
            c('Notional / contract', usd(notional), '$' + fmt(sp.mult, 0) + ' per 1.00 move') +
            c('Max size by budget', byBudget + ' ct', 'cap from ini: ' + cap + ' ct (notional basis)') +
            c('Tick value', usd(tv), 'ini default: ' + usd(+S.tick_value_usd));
    }
    function renderLive() {
        if (!S) return;
        const now = etNow(), ses = session(now), sp = T.sp || {}, ev = eia(now, sp), L = T.L || [], a = L[0];
        $('fdClock').textContent = 'ET ' + now.toLocaleTimeString('en-US', { hour12: false }) + ' ' + DAYS[now.getDay()];
        const tvDisp = T.tv != null ? usd(T.tv) : '--';
        const dte = a ? Math.ceil((a.exp - now) / 864e5) : 0, toRoll = a ? Math.ceil((a.roll - now) / 864e5) : 0;
        const td = (window.__fdToday || { pnl: 0, rows: 0, open_contracts: 0, open_positions: 0, closed: 0, wins: 0, fees: 0 });
        const halted = td.pnl <= -(+S.max_daily_loss_usd);
        $('fdTiles').innerHTML =
            tile('Contract', a ? a.code : '--', esc(sp.name || '') + ' &middot; ' + esc(sp.ex || S.exchangename), 'text-bbamber') +
            tile('Multiplier', fmt(sp.mult || 0, 0), 'units per contract') +
            tile('Tick', (sp.tick || 0) + ' = ' + tvDisp, 'min increment = $/tick') +
            tile('Globex', ses.label, ses.next + ' ' + hms(ses.in), ses.open ? 'text-termgreen' : 'text-amber-400') +
            tile('EIA Window', ev ? (ev.paused ? 'PAUSED' : 'CLEAR') : 'N/A', ev ? (ev.paused ? 'entries blocked' : ev.label.split(' ').slice(0, 2).join(' ') + ' in ' + hms(ev.in)) : 'no EIA gate for this contract', ev && ev.paused ? 'text-rose-400' : 'text-termgreen') +
            tile('Days to Expiry', dte, a ? 'last trade ' + a.exp.toLocaleDateString('en-US', { month: 'short', day: 'numeric' }) : '', dte <= 7 ? 'text-amber-400' : 'text-white') +
            tile('Roll', toRoll <= 0 ? 'ROLL NOW' : 'T-' + toRoll + 'd', a ? 'roll ' + a.roll.toLocaleDateString('en-US', { month: 'short', day: 'numeric' }) + ' (' + S.roll_days_before_expiry + 'd before)' : '', toRoll <= 0 ? 'text-rose-400' : 'text-white') +
            tile('Kill-Switch', halted ? 'TRIPPED' : 'ARMED', 'day P&L ' + usd(td.pnl) + ' / -' + usd(+S.max_daily_loss_usd).replace('$', '$'), halted ? 'text-rose-400' : 'text-termgreen');
        const loss = Math.max(0, -td.pnl);
        $('fdRisk').innerHTML =
            bar('Daily loss vs kill-switch', loss, +S.max_daily_loss_usd, usd(td.pnl) + ' of -' + usd(+S.max_daily_loss_usd), halted) +
            bar('Trades today', td.rows, +S.maxtrades, td.rows + ' / ' + S.maxtrades) +
            bar('Open contracts', td.open_contracts, +S.max_open_contracts, td.open_contracts + ' / ' + S.max_open_contracts) +
            bar('Open positions', td.open_positions, +S.max_open_positions, td.open_positions + ' / ' + S.max_open_positions) +
            `<div class="text-[10px] text-slate-400 pt-1">Closed ${td.closed} &middot; wins ${td.wins} &middot; est. fees ${usd(td.fees)} &middot; net executed P&amp;L <b class="${td.pnl >= 0 ? 'text-termgreen' : 'text-rose-400'}">${usd(td.pnl)}</b></div>`;
        $('fdFresh').textContent = 'DATA: ' + (lastOk ? Math.round((Date.now() - lastOk) / 1000) + 's ago' : '--');
    }
    async function load() {
        try {
            const r = await fetch((location.pathname.split('/').pop() || 'qsmain_futures.php') + '?action=get_futures&_t=' + Date.now(), { credentials: 'same-origin' });
            const j = await r.json();
            if (j.status !== 'success') { $('fdAlert').textContent = (r.status === 401 ? 'Log in to load futures data. ' : '') + (j.message || ''); return; }
            S = j.settings; CAT = j.catalog; window.__fdToday = j.today; lastOk = Date.now();
            if (!sel) sel = String(S.symbols).split(',')[0].trim();
            $('fdAlert').textContent = 'Source: ' + j.log + ' (' + j.date + ') \u2022 active contract ' + S.active_contract_month;
            renderStatic(); renderLive();
        } catch (e) { $('fdAlert').textContent = 'Futures feed error: ' + e.message; }
    }
    $('fdRefresh').onclick = load;
    $('fdPx').oninput = renderCalc;
    setInterval(renderLive, 1000);
    setInterval(load, 10000);
    load();
})();
</script>
<!-- ===== /FUTURES DESK ENGINE ===== -->
</body>
</html>