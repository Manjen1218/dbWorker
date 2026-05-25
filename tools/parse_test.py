#!/usr/bin/python3
"""
Log Parser CLI Tool

This script allows parsing of a single `.cap` log file or batch parsing of a folder
of `.cap` files using JSON-defined rules. The parsed data can be printed or saved
to a CSV file.

Usage:
    - Parse a single file:
        python your_script.py --json_rule rules.json --cap file.cap

    - Parse a folder and output to CSV:
        python your_script.py --json_rule rules.json --folder logs/ --csv output.csv
"""

import os
import json
import sys
import argparse

# Add parent directory to sys.path to enable imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ParseEngine.engine.ParseEngineData import ParseEngineData
from ParseEngine.engine.ParseEngine import ParseEngine
from core.Logger import Logger


def single_file_test(capfilename: str, rules: dict, logger: Logger) -> None:
    """
    Parse a single .cap log file and print the parsed result.

    Args:
        capfilename (str): Path to the .cap file to parse.
        rules (dict): JSON parsing rules already loaded from file.
        logger (Logger): Logger instance for output.

    Returns:
        None
    """
    if not os.path.exists(capfilename):
        logger.log_error(f"Log file not found: {capfilename}")
        return

    logger.log_info(f"Parsing single file: {capfilename}")
    parser = ParseEngineData()
    success = parser.parse_engine(capfilename, rules)

    if not success:
        logger.log_error("Parse failed.")
    else:
        logger.log_ok("Parse succeeded. Parsed variables:")
        for k, v in parser.items():
            logger.log_info(f"  {k} = \"{v}\"")


def folder_parser_to_csv(sfolder: str, rules: dict, csvfilename: str, logger: Logger) -> None:
    """
    Parse all .cap files in a folder (recursively) and save results to a CSV.

    Args:
        sfolder (str): Root folder containing .cap files.
        rules (dict): JSON parsing rules already loaded from file.
        csvfilename (str): Path to the output CSV file.
        logger (Logger): Logger instance for output.

    Returns:
        None
    """
    logger.log_info(f"Parsing folder: {sfolder}")
    logger.log_info(f"Output CSV: {csvfilename}")
    folder_parser = ParseEngine()
    stats = folder_parser.parse_folder_to_csv(sfolder, rules, csvfilename)
    logger.log_ok(f"Folder parse complete: Total={stats['total_files']}, "
                  f"Success={stats['successful_parses']}, Fail={stats['failed_parses']}")

import csv
def parse_golden_files(golden_files: list, rule_path: str, logger: Logger, csv_path: str):
    """
    Parse the .cap in golden_files and only parse the selective_fields.
    """
    if not os.path.exists(rule_path):
        logger.log_error(f"Rule file not found: {rule_path}")
        return
    with open(rule_path, 'r', encoding='utf-8') as f:
        rules = json.load(f)
    selective_fields = ["fullpath", "tbeg", "tend", "test_pc_ip", "jig"]
    results = []
    for capfilename in golden_files:
        logger.log_info(f"Parsing golden file: {capfilename}")
        parser = ParseEngineData(selective_fields=selective_fields)
        success = parser.parse_engine(capfilename, rules)
        if not success:
            logger.log_error(f"Parse failed: {capfilename}")
            row = {field: "" for field in selective_fields}
            row["fullpath"] = capfilename
        else:
            row_dict = dict(parser.items())
            row = {field: row_dict.get(field, "") for field in selective_fields}
        results.append(row)
    # Write to CSV
    with open(csv_path, "w", newline='', encoding='utf-8') as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=selective_fields)
        writer.writeheader()
        for row in results:
            writer.writerow(row)
    logger.log_ok(f"CSV output written to {csv_path}")

def main() -> None:
    """
    Main entry point for the script.

    Parses CLI arguments and invokes appropriate parsing function:
        - If --cap is provided: parse single file and print result.
        - If --folder and --csv are provided: parse folder and output to CSV.

    Constraints:
        - --json_rule is always required.
        - Either --cap OR (--folder AND --csv) must be specified.

    Returns:
        None
    """
    parser = argparse.ArgumentParser(description="Log Parser with JSON Rules")
    parser.add_argument('--json_rule', required=True, help="Path to JSON rule file")
    parser.add_argument('--cap', help="Path to a single .cap file")
    parser.add_argument('--folder', help="Folder path to recursively parse .cap files")
    parser.add_argument('--csv', help="Output CSV file path")

    args = parser.parse_args()
    logger = Logger(log_prefix="parse_engine")

    if not os.path.exists(args.json_rule):
        logger.log_error(f"JSON rule file not found: {args.json_rule}")
        return

    with open(args.json_rule, 'r', encoding='utf-8') as f:
        rules = json.load(f)

    if args.folder and args.csv:
        folder_parser_to_csv(args.folder, rules, args.csv, logger)
    elif args.cap and not args.folder and not args.csv:
        single_file_test(args.cap, rules, logger)
    else:
        logger.log_error("Invalid argument combination.")
        logger.log_info("Must provide either:")
        logger.log_info("  --cap [file] OR (--folder [dir] AND --csv [file])")
        return

if __name__ == "__main__":
    
    # ./ParseTest.py --json_rule ./sku_setting/k2v5_yrk10_pt.json --folder /mnt/FTP_log/-APL/EN1DQNSN1-0821-APL_K2V5-YRK10/PT --csv ./yrk10.csv
    # ./ParseTest.py --json_rule ./sku_setting/k2v5_yrk10_pt.json --cap /mnt/FTP_log/-APL/EN1DQNSN1-0821-APL_K2V5-YRK10/PT/20250305/FAIL/C509170441_FAIL_N_1_134322.cap
    # ./ParseTest.py --json_rule ./sku_setting/k2v5_yrk10_pt.json --cap /mnt/FTP_log/-APL/EN1DQNSN1-0821-APL_K2V5-YRK10/PT/20250507/PASS/C509170414_PASS_N_4_140030.cap
    
    
    gold_files = [
        '/mnt/FTP_log/-APL/EN1DQNSN1-0821-APL_K2V5-YRK10/PT/20250516/PASS/C514074367_PASS_Y_2_132707.cap',
        '/mnt/FTP_log/-APL/EN1DQNSN1-0821-APL_K2V5-JRD03-R/PT/20250520/PASS/C506089026_PASS_Y_1_063822.cap'
        '/mnt/FTP_log/-APL/EN1QQNSN-0723-APL_K2V6-AIC10/PT/20250520/PASS/C519008203_PASS_Y_5_015526.cap',
        '/mnt/FTP_log/-APL/EN1QQNSN-0723-APL_K2V6-AIC20/PT/20250520/PASS/C519186959_PASS_Y_1_055834.cap',
        '/mnt/FTP_log/-APL/EN1QQNSN-0723-APL_K2V6-JRD10/PT/20250520/PASS/C518122716_PASS_Y_1_043303.cap',
        '/mnt/FTP_log/-APL/EN1QQNSN-0723-APL_K2V6-JRD10/PT-S/20250520/PASS/C518122716_PASS_Y_3_PTS_063826.cap',
        '/mnt/FTP_log/-APL/EN4VFNSN1-0217-APL_K2X-N_respin/PT/20250520/PASS/C519004311_PASS_Y_6_081435.cap',
        '/mnt/FTP_log/-APL/EN4VFNSN1-0217-APL_K2X-N_respin/PT-S/20250520/PASS/C519004311_PASS_Y_1_091524.cap',
        '/mnt/FTP_log/-APL/EN4VFNSN1-0217-APL_K2X-N2/PT/20250519/PASS/C517289918_PASS_Y_2_104231.cap'
    ]
    
    logger = Logger(log_prefix="parse_engine")
    with open("./ParseEngine/sku_setting/k2v5_jrd03r/k2v5_jrd03r_pt.json", 'r', encoding='UTF-8') as f:
        rule = json.load (f)
    single_file_test('/mnt/FTP_log/-APL/EN1DQNSN1-0821-APL_K2V5-JRD03-R/PT/20260206/PASS/C549460160_PASS_Y_7_153004.cap', rule, logger)
    #folder_parser_to_csv("/mnt/FTP_log/-APL/EN1DQNSN1-0821-APL_K2V5-JRD03-R/PT-S",rule,"./ParseEngine/output/result_k2v5_jrd03r_pts.csv",logger)
    """
    import csv
    logger = Logger(log_prefix="parse_engine")
    corrupted_csv_path = "./tools/corrupted files.csv"
    gold_files = []
    with open(corrupted_csv_path, newline='', encoding='utf-8') as csvfile:
        reader = csv.reader(csvfile)
        for row in reader:
            if row and row[0].strip():
                gold_files.append(row[0].strip())
    rule_path = "./ParseEngine/sku_setting/k2v5_jrd03r/k2v5_jrd03r_pt.json"
    csv_path = "corrupted_files_output.csv"
    parse_golden_files(gold_files, rule_path, logger, csv_path)
    """
    #main()
