
       IDENTIFICATION DIVISION.
       PROGRAM-ID. A06ET01.
       AUTHOR. MIGRATION-TEAM.
       DATE-WRITTEN. 2026-01-07.
      *****************************************************************
      * A06ET01 - CUSTOMER ORDER PROCESSING SYSTEM       *
      * PURPOSE: PROCESS CUSTOMER ORDERS, VALIDATE DATA, CALCULATE   *
      *          TOTALS, APPLY BUSINESS RULES, AND GENERATE REPORTS  *
      * INPUT FILES: CUSTOMER-MASTER, ORDER-TRANSACTIONS,            *
      *              PRODUCT-CATALOG, PRICING-RULES                  *
      * OUTPUT FILES: VALIDATED-ORDERS, REJECTED-ORDERS,             *
      *               SUMMARY-REPORT, AUDIT-LOG                      *
      *****************************************************************
       
       ENVIRONMENT DIVISION.
       CONFIGURATION SECTION.
       SOURCE-COMPUTER. IBM-MAINFRAME.
       OBJECT-COMPUTER. IBM-MAINFRAME.
       
       INPUT-OUTPUT SECTION.
       FILE-CONTROL.
           SELECT CUSTOMER-MASTER-FILE
               ASSIGN TO 'CUSTMAST.DAT'
               ORGANIZATION IS INDEXED
               ACCESS MODE IS RANDOM
               RECORD KEY IS CM-CUSTOMER-ID
               FILE STATUS IS WS-CUST-STATUS.
               
           SELECT ORDER-TRANS-FILE
               ASSIGN TO 'ORDTRANS.DAT'
               ORGANIZATION IS SEQUENTIAL
               ACCESS MODE IS SEQUENTIAL
               FILE STATUS IS WS-ORDER-STATUS.
               
           SELECT PRODUCT-CATALOG-FILE
               ASSIGN TO 'PRODCAT.DAT'
               ORGANIZATION IS INDEXED
               ACCESS MODE IS RANDOM
               RECORD KEY IS PC-PRODUCT-ID
               FILE STATUS IS WS-PROD-STATUS.
               
           SELECT PRICING-RULES-FILE
               ASSIGN TO 'PRICERULE.DAT'
               ORGANIZATION IS SEQUENTIAL
               ACCESS MODE IS SEQUENTIAL
               FILE STATUS IS WS-PRICE-STATUS.
               
           SELECT VALIDATED-ORDERS-FILE
               ASSIGN TO 'VALIDORD.OUT'
               ORGANIZATION IS SEQUENTIAL
               FILE STATUS IS WS-VALID-STATUS.
               
           SELECT REJECTED-ORDERS-FILE
               ASSIGN TO 'REJECTORD.OUT'
               ORGANIZATION IS SEQUENTIAL
               FILE STATUS IS WS-REJECT-STATUS.
               
           SELECT SUMMARY-REPORT-FILE
               ASSIGN TO 'SUMMARY.RPT'
               ORGANIZATION IS SEQUENTIAL
               FILE STATUS IS WS-SUMMARY-STATUS.
               
           SELECT AUDIT-LOG-FILE
               ASSIGN TO 'AUDIT.LOG'
               ORGANIZATION IS SEQUENTIAL
               FILE STATUS IS WS-AUDIT-STATUS.
       
       DATA DIVISION.
       FILE SECTION.
       
       FD  CUSTOMER-MASTER-FILE.
       01  CUSTOMER-MASTER-RECORD.
           05  CM-CUSTOMER-ID           PIC 9(10).
           05  CM-CUSTOMER-NAME         PIC X(50).
           05  CM-CUSTOMER-TYPE         PIC X(2).
               88  CM-RETAIL            VALUE 'RT'.
               88  CM-WHOLESALE         VALUE 'WS'.
               88  CM-ENTERPRISE        VALUE 'EN'.
           05  CM-CREDIT-LIMIT          PIC 9(9)V99.
           05  CM-CURRENT-BALANCE       PIC 9(9)V99.
           05  CM-DISCOUNT-TIER         PIC 9(2).
           05  CM-STATUS                PIC X(1).
               88  CM-ACTIVE            VALUE 'A'.
               88  CM-SUSPENDED         VALUE 'S'.
               88  CM-CLOSED            VALUE 'C'.
           05  CM-REGION-CODE           PIC X(3).
           05  CM-LAST-ORDER-DATE       PIC 9(8).
           05  CM-LOYALTY-POINTS        PIC 9(7).
       
       FD  ORDER-TRANS-FILE.
       01  ORDER-TRANSACTION-RECORD.
           05  OT-ORDER-ID              PIC 9(12).
           05  OT-CUSTOMER-ID           PIC 9(10).
           05  OT-ORDER-DATE            PIC 9(8).
           05  OT-ORDER-TIME            PIC 9(6).
           05  OT-PRODUCT-ID            PIC X(15).
           05  OT-QUANTITY              PIC 9(5).
           05  OT-UNIT-PRICE            PIC 9(7)V99.
           05  OT-DISCOUNT-PCT          PIC 9(2)V99.
           05  OT-TAX-RATE              PIC 9(2)V99.
           05  OT-SHIPPING-METHOD       PIC X(2).
           05  OT-PRIORITY-FLAG         PIC X(1).
           05  OT-SALES-CHANNEL         PIC X(3).
           05  OT-PROMO-CODE            PIC X(10).
       
       FD  PRODUCT-CATALOG-FILE.
       01  PRODUCT-CATALOG-RECORD.
           05  PC-PRODUCT-ID            PIC X(15).
           05  PC-PRODUCT-NAME          PIC X(60).
           05  PC-CATEGORY-CODE         PIC X(5).
           05  PC-BASE-PRICE            PIC 9(7)V99.
           05  PC-COST-PRICE            PIC 9(7)V99.
           05  PC-STOCK-QUANTITY        PIC 9(7).
           05  PC-REORDER-LEVEL         PIC 9(5).
           05  PC-WEIGHT                PIC 9(5)V99.
           05  PC-TAXABLE-FLAG          PIC X(1).
           05  PC-STATUS                PIC X(1).
               88  PC-ACTIVE            VALUE 'A'.
               88  PC-DISCONTINUED      VALUE 'D'.
       
       FD  PRICING-RULES-FILE.
       01  PRICING-RULES-RECORD.
           05  PR-RULE-ID               PIC 9(5).
           05  PR-CUSTOMER-TYPE         PIC X(2).
           05  PR-PRODUCT-CATEGORY      PIC X(5).
           05  PR-MIN-QUANTITY          PIC 9(5).
           05  PR-MAX-QUANTITY          PIC 9(5).
           05  PR-DISCOUNT-PCT          PIC 9(2)V99.
           05  PR-EFFECTIVE-DATE        PIC 9(8).
           05  PR-EXPIRY-DATE           PIC 9(8).
       
       FD  VALIDATED-ORDERS-FILE.
       01  VALIDATED-ORDER-RECORD.
           05  VO-ORDER-ID              PIC 9(12).
           05  VO-CUSTOMER-ID           PIC 9(10).
           05  VO-CUSTOMER-NAME         PIC X(50).
           05  VO-PRODUCT-ID            PIC X(15).
           05  VO-PRODUCT-NAME          PIC X(60).
           05  VO-QUANTITY              PIC 9(5).
           05  VO-UNIT-PRICE            PIC 9(7)V99.
           05  VO-SUBTOTAL              PIC 9(9)V99.
           05  VO-DISCOUNT-AMOUNT       PIC 9(7)V99.
           05  VO-TAX-AMOUNT            PIC 9(7)V99.
           05  VO-TOTAL-AMOUNT          PIC 9(9)V99.
           05  VO-PROFIT-MARGIN         PIC 9(5)V99.
           05  VO-PROCESSING-DATE       PIC 9(8).
       
       FD  REJECTED-ORDERS-FILE.
       01  REJECTED-ORDER-RECORD.
           05  RO-ORDER-ID              PIC 9(12).
           05  RO-CUSTOMER-ID           PIC 9(10).
           05  RO-REJECTION-CODE        PIC X(3).
           05  RO-REJECTION-REASON      PIC X(100).
           05  RO-PROCESSING-DATE       PIC 9(8).
       
       FD  SUMMARY-REPORT-FILE.
       01  SUMMARY-REPORT-RECORD        PIC X(132).
       
       FD  AUDIT-LOG-FILE.
       01  AUDIT-LOG-RECORD             PIC X(200).
       
       WORKING-STORAGE SECTION.
       
       01  WS-FILE-STATUS-FIELDS.
           05  WS-CUST-STATUS           PIC X(2).
           05  WS-ORDER-STATUS          PIC X(2).
           05  WS-PROD-STATUS           PIC X(2).
           05  WS-PRICE-STATUS          PIC X(2).
           05  WS-VALID-STATUS          PIC X(2).
           05  WS-REJECT-STATUS         PIC X(2).
           05  WS-SUMMARY-STATUS        PIC X(2).
           05  WS-AUDIT-STATUS          PIC X(2).
       
       01  WS-CONTROL-FIELDS.
           05  WS-EOF-ORDER-FLAG        PIC X(1) VALUE 'N'.
               88  WS-EOF-ORDER         VALUE 'Y'.
           05  WS-EOF-PRICE-FLAG        PIC X(1) VALUE 'N'.
               88  WS-EOF-PRICE         VALUE 'Y'.
           05  WS-CURRENT-DATE-FIELDS.
               10  WS-CURRENT-DATE      PIC 9(8).
               10  WS-CURRENT-TIME      PIC 9(6).
       
       01  WS-COUNTERS.
           05  WS-ORDERS-READ           PIC 9(7) VALUE ZERO.
           05  WS-ORDERS-VALIDATED      PIC 9(7) VALUE ZERO.
           05  WS-ORDERS-REJECTED       PIC 9(7) VALUE ZERO.
           05  WS-CUSTOMER-NOT-FOUND    PIC 9(5) VALUE ZERO.
           05  WS-PRODUCT-NOT-FOUND     PIC 9(5) VALUE ZERO.
           05  WS-CREDIT-LIMIT-EXCEED   PIC 9(5) VALUE ZERO.
           05  WS-INVALID-QUANTITY      PIC 9(5) VALUE ZERO.
           05  WS-INACTIVE-CUSTOMER     PIC 9(5) VALUE ZERO.
       
       01  WS-ACCUMULATOR-FIELDS.
           05  WS-TOTAL-ORDER-VALUE     PIC 9(11)V99 VALUE ZERO.
           05  WS-TOTAL-DISCOUNT        PIC 9(11)V99 VALUE ZERO.
           05  WS-TOTAL-TAX             PIC 9(11)V99 VALUE ZERO.
           05  WS-TOTAL-PROFIT          PIC 9(11)V99 VALUE ZERO.
       
       01  WS-CALCULATION-FIELDS.
           05  WS-SUBTOTAL              PIC 9(9)V99.
           05  WS-DISCOUNT-AMOUNT       PIC 9(7)V99.
           05  WS-TAX-AMOUNT            PIC 9(7)V99.
           05  WS-TOTAL-AMOUNT          PIC 9(9)V99.
           05  WS-PROFIT-MARGIN         PIC 9(5)V99.
           05  WS-COST-AMOUNT           PIC 9(9)V99.
           05  WS-AVAILABLE-CREDIT      PIC 9(9)V99.
           05  WS-APPLIED-DISCOUNT      PIC 9(2)V99.
       
       01  WS-PRICING-RULE-TABLE.
           05  WS-PRICING-RULE OCCURS 100 TIMES
                               INDEXED BY PR-IDX.
               10  WS-PR-RULE-ID        PIC 9(5).
               10  WS-PR-CUST-TYPE      PIC X(2).
               10  WS-PR-PROD-CAT       PIC X(5).
               10  WS-PR-MIN-QTY        PIC 9(5).
               10  WS-PR-MAX-QTY        PIC 9(5).
               10  WS-PR-DISCOUNT       PIC 9(2)V99.
       
       01  WS-PRICING-RULE-COUNT        PIC 9(3) VALUE ZERO.
       
       01  WS-REPORT-LINES.
           05  WS-REPORT-HEADER-1.
               10  FILLER               PIC X(50) VALUE SPACES.
               10  FILLER               PIC X(32) 
                   VALUE 'ORDER PROCESSING SUMMARY REPORT'.
           05  WS-REPORT-HEADER-2.
               10  FILLER               PIC X(10) VALUE 'DATE: '.
               10  WS-RPT-DATE          PIC 9(8).
               10  FILLER               PIC X(5) VALUE SPACES.
               10  FILLER               PIC X(10) VALUE 'TIME: '.
               10  WS-RPT-TIME          PIC 9(6).
           05  WS-REPORT-LINE-1.
               10  FILLER               PIC X(30) 
                   VALUE 'TOTAL ORDERS PROCESSED: '.
               10  WS-RPT-ORDERS-READ   PIC ZZZ,ZZ9.
           05  WS-REPORT-LINE-2.
               10  FILLER               PIC X(30) 
                   VALUE 'ORDERS VALIDATED: '.
               10  WS-RPT-ORDERS-VALID  PIC ZZZ,ZZ9.
           05  WS-REPORT-LINE-3.
               10  FILLER               PIC X(30) 
                   VALUE 'ORDERS REJECTED: '.
               10  WS-RPT-ORDERS-REJECT PIC ZZZ,ZZ9.
           05  WS-REPORT-LINE-4.
               10  FILLER               PIC X(30) 
                   VALUE 'TOTAL ORDER VALUE: $'.
               10  WS-RPT-ORDER-VALUE   PIC ZZZ,ZZZ,ZZ9.99.
           05  WS-REPORT-LINE-5.
               10  FILLER               PIC X(30) 
                   VALUE 'TOTAL DISCOUNTS: $'.
               10  WS-RPT-DISCOUNT      PIC ZZZ,ZZZ,ZZ9.99.
           05  WS-REPORT-LINE-6.
               10  FILLER               PIC X(30) 
                   VALUE 'TOTAL TAX: $'.
               10  WS-RPT-TAX           PIC ZZZ,ZZZ,ZZ9.99.
           05  WS-REPORT-LINE-7.
               10  FILLER               PIC X(30) 
                   VALUE 'TOTAL PROFIT: $'.
               10  WS-RPT-PROFIT        PIC ZZZ,ZZZ,ZZ9.99.
       
       01  WS-REJECTION-MESSAGES.
           05  WS-REJECT-CUST-NOT-FOUND PIC X(100)
               VALUE 'CUSTOMER NOT FOUND IN MASTER FILE'.
           05  WS-REJECT-PROD-NOT-FOUND PIC X(100)
               VALUE 'PRODUCT NOT FOUND IN CATALOG'.
           05  WS-REJECT-CREDIT-EXCEED  PIC X(100)
               VALUE 'ORDER EXCEEDS CUSTOMER CREDIT LIMIT'.
           05  WS-REJECT-INVALID-QTY    PIC X(100)
               VALUE 'INVALID QUANTITY - MUST BE GREATER THAN ZERO'.
           05  WS-REJECT-INACTIVE-CUST  PIC X(100)
               VALUE 'CUSTOMER ACCOUNT IS INACTIVE OR SUSPENDED'.
           05  WS-REJECT-PROD-INACTIVE  PIC X(100)
               VALUE 'PRODUCT IS DISCONTINUED OR INACTIVE'.
           05  WS-REJECT-INSUFF-STOCK   PIC X(100)
               VALUE 'INSUFFICIENT STOCK AVAILABLE'.
       
       PROCEDURE DIVISION.
       
       0000-MAIN-PROCESS.
           PERFORM 1000-INITIALIZATION
           PERFORM 2000-LOAD-PRICING-RULES
           PERFORM 3000-PROCESS-ORDERS
               UNTIL WS-EOF-ORDER
           PERFORM 4000-GENERATE-SUMMARY-REPORT
           PERFORM 9000-TERMINATION
           STOP RUN.
       
       1000-INITIALIZATION.
           DISPLAY 'STARTING ORDER PROCESSING ETL'
           ACCEPT WS-CURRENT-DATE FROM DATE YYYYMMDD
           ACCEPT WS-CURRENT-TIME FROM TIME
           
           OPEN INPUT  CUSTOMER-MASTER-FILE
                       ORDER-TRANS-FILE
                       PRODUCT-CATALOG-FILE
                       PRICING-RULES-FILE
           OPEN OUTPUT VALIDATED-ORDERS-FILE
                       REJECTED-ORDERS-FILE
                       SUMMARY-REPORT-FILE
                       AUDIT-LOG-FILE
           
           IF WS-CUST-STATUS NOT = '00'
               DISPLAY 'ERROR OPENING CUSTOMER MASTER FILE: '
                       WS-CUST-STATUS
               PERFORM 9000-TERMINATION
               STOP RUN
           END-IF
           
           PERFORM 1100-WRITE-AUDIT-LOG
           DISPLAY 'INITIALIZATION COMPLETE'.
       
       1100-WRITE-AUDIT-LOG.
           MOVE SPACES TO AUDIT-LOG-RECORD
           STRING 'PROCESS STARTED AT: '
                  WS-CURRENT-DATE
                  ' '
                  WS-CURRENT-TIME
                  DELIMITED BY SIZE
                  INTO AUDIT-LOG-RECORD
           WRITE AUDIT-LOG-RECORD.
       
       2000-LOAD-PRICING-RULES.
           DISPLAY 'LOADING PRICING RULES'
           MOVE ZERO TO WS-PRICING-RULE-COUNT
           
           PERFORM UNTIL WS-EOF-PRICE OR WS-PRICING-RULE-COUNT >= 100
               READ PRICING-RULES-FILE
                   AT END
                       SET WS-EOF-PRICE TO TRUE
                   NOT AT END
                       ADD 1 TO WS-PRICING-RULE-COUNT
                       SET PR-IDX TO WS-PRICING-RULE-COUNT
                       MOVE PR-RULE-ID TO 
                           WS-PR-RULE-ID(PR-IDX)
                       MOVE PR-CUSTOMER-TYPE TO 
                           WS-PR-CUST-TYPE(PR-IDX)
                       MOVE PR-PRODUCT-CATEGORY TO 
                           WS-PR-PROD-CAT(PR-IDX)
                       MOVE PR-MIN-QUANTITY TO 
                           WS-PR-MIN-QTY(PR-IDX)
                       MOVE PR-MAX-QUANTITY TO 
                           WS-PR-MAX-QTY(PR-IDX)
                       MOVE PR-DISCOUNT-PCT TO 
                           WS-PR-DISCOUNT(PR-IDX)
               END-READ
           END-PERFORM
           
           DISPLAY 'LOADED ' WS-PRICING-RULE-COUNT ' PRICING RULES'.
       
       3000-PROCESS-ORDERS.
           READ ORDER-TRANS-FILE
               AT END
                   SET WS-EOF-ORDER TO TRUE
               NOT AT END
                   ADD 1 TO WS-ORDERS-READ
                   PERFORM 3100-VALIDATE-ORDER
           END-READ.
       
       3100-VALIDATE-ORDER.
           MOVE 'N' TO WS-EOF-ORDER-FLAG
           
           PERFORM 3200-VALIDATE-CUSTOMER
           
           IF WS-EOF-ORDER-FLAG = 'N'
               PERFORM 3300-VALIDATE-PRODUCT
           END-IF
           
           IF WS-EOF-ORDER-FLAG = 'N'
               PERFORM 3400-VALIDATE-QUANTITY
           END-IF
           
           IF WS-EOF-ORDER-FLAG = 'N'
               PERFORM 3500-CALCULATE-ORDER-TOTALS
           END-IF
           
           IF WS-EOF-ORDER-FLAG = 'N'
               PERFORM 3600-CHECK-CREDIT-LIMIT
           END-IF
           
           IF WS-EOF-ORDER-FLAG = 'N'
               PERFORM 3700-WRITE-VALIDATED-ORDER
           END-IF.
       
       3200-VALIDATE-CUSTOMER.
           MOVE OT-CUSTOMER-ID TO CM-CUSTOMER-ID
           READ CUSTOMER-MASTER-FILE
               INVALID KEY
                   ADD 1 TO WS-CUSTOMER-NOT-FOUND
                   MOVE 'CNF' TO RO-REJECTION-CODE
                   MOVE WS-REJECT-CUST-NOT-FOUND 
                       TO RO-REJECTION-REASON
                   PERFORM 3800-WRITE-REJECTED-ORDER
                   MOVE 'Y' TO WS-EOF-ORDER-FLAG
               NOT INVALID KEY
                   IF NOT CM-ACTIVE
                       ADD 1 TO WS-INACTIVE-CUSTOMER
                       MOVE 'IAC' TO RO-REJECTION-CODE
                       MOVE WS-REJECT-INACTIVE-CUST 
                           TO RO-REJECTION-REASON
                       PERFORM 3800-WRITE-REJECTED-ORDER
                       MOVE 'Y' TO WS-EOF-ORDER-FLAG
                   END-IF
           END-READ.
       
       3300-VALIDATE-PRODUCT.
           MOVE OT-PRODUCT-ID TO PC-PRODUCT-ID
           READ PRODUCT-CATALOG-FILE
               INVALID KEY
                   ADD 1 TO WS-PRODUCT-NOT-FOUND
                   MOVE 'PNF' TO RO-REJECTION-CODE
                   MOVE WS-REJECT-PROD-NOT-FOUND 
                       TO RO-REJECTION-REASON
                   PERFORM 3800-WRITE-REJECTED-ORDER
                   MOVE 'Y' TO WS-EOF-ORDER-FLAG
               NOT INVALID KEY
                   IF NOT PC-ACTIVE
                       MOVE 'PIA' TO RO-REJECTION-CODE
                       MOVE WS-REJECT-PROD-INACTIVE 
                           TO RO-REJECTION-REASON
                       PERFORM 3800-WRITE-REJECTED-ORDER
                       MOVE 'Y' TO WS-EOF-ORDER-FLAG
                   ELSE
                       IF OT-QUANTITY > PC-STOCK-QUANTITY
                           MOVE 'IST' TO RO-REJECTION-CODE
                           MOVE WS-REJECT-INSUFF-STOCK 
                               TO RO-REJECTION-REASON
                           PERFORM 3800-WRITE-REJECTED-ORDER
                           MOVE 'Y' TO WS-EOF-ORDER-FLAG
                       END-IF
                   END-IF
           END-READ.
       
       3400-VALIDATE-QUANTITY.
           IF OT-QUANTITY <= ZERO
               ADD 1 TO WS-INVALID-QUANTITY
               MOVE 'IQT' TO RO-REJECTION-CODE
               MOVE WS-REJECT-INVALID-QTY TO RO-REJECTION-REASON
               PERFORM 3800-WRITE-REJECTED-ORDER
               MOVE 'Y' TO WS-EOF-ORDER-FLAG
           END-IF.
       
       3500-CALCULATE-ORDER-TOTALS.
           COMPUTE WS-SUBTOTAL = OT-QUANTITY * PC-BASE-PRICE
           
           PERFORM 3510-APPLY-PRICING-RULES
           
           COMPUTE WS-DISCOUNT-AMOUNT = 
               WS-SUBTOTAL * WS-APPLIED-DISCOUNT / 100
           
           IF PC-TAXABLE-FLAG = 'Y'
               COMPUTE WS-TAX-AMOUNT = 
                   (WS-SUBTOTAL - WS-DISCOUNT-AMOUNT) * 
                   OT-TAX-RATE / 100
           ELSE
               MOVE ZERO TO WS-TAX-AMOUNT
           END-IF
           
           COMPUTE WS-TOTAL-AMOUNT = 
               WS-SUBTOTAL - WS-DISCOUNT-AMOUNT + WS-TAX-AMOUNT
           
           COMPUTE WS-COST-AMOUNT = OT-QUANTITY * PC-COST-PRICE
           COMPUTE WS-PROFIT-MARGIN = 
               WS-TOTAL-AMOUNT - WS-COST-AMOUNT.
       
       3510-APPLY-PRICING-RULES.
           MOVE OT-DISCOUNT-PCT TO WS-APPLIED-DISCOUNT
           
           PERFORM VARYING PR-IDX FROM 1 BY 1
               UNTIL PR-IDX > WS-PRICING-RULE-COUNT
               IF WS-PR-CUST-TYPE(PR-IDX) = CM-CUSTOMER-TYPE
                   IF OT-QUANTITY >= WS-PR-MIN-QTY(PR-IDX)
                       IF OT-QUANTITY <= WS-PR-MAX-QTY(PR-IDX)
                           IF WS-PR-DISCOUNT(PR-IDX) > 
                              WS-APPLIED-DISCOUNT
                               MOVE WS-PR-DISCOUNT(PR-IDX) TO
                                   WS-APPLIED-DISCOUNT
                           END-IF
                       END-IF
                   END-IF
               END-IF
           END-PERFORM.
       
       3600-CHECK-CREDIT-LIMIT.
           COMPUTE WS-AVAILABLE-CREDIT = 
               CM-CREDIT-LIMIT - CM-CURRENT-BALANCE
           
           IF WS-TOTAL-AMOUNT > WS-AVAILABLE-CREDIT
               ADD 1 TO WS-CREDIT-LIMIT-EXCEED
               MOVE 'CLE' TO RO-REJECTION-CODE
               MOVE WS-REJECT-CREDIT-EXCEED TO RO-REJECTION-REASON
               PERFORM 3800-WRITE-REJECTED-ORDER
               MOVE 'Y' TO WS-EOF-ORDER-FLAG
           END-IF.
       
       3700-WRITE-VALIDATED-ORDER.
           MOVE OT-ORDER-ID TO VO-ORDER-ID
           MOVE OT-CUSTOMER-ID TO VO-CUSTOMER-ID
           MOVE CM-CUSTOMER-NAME TO VO-CUSTOMER-NAME
           MOVE OT-PRODUCT-ID TO VO-PRODUCT-ID
           MOVE PC-PRODUCT-NAME TO VO-PRODUCT-NAME
           MOVE OT-QUANTITY TO VO-QUANTITY
           MOVE PC-BASE-PRICE TO VO-UNIT-PRICE
           MOVE WS-SUBTOTAL TO VO-SUBTOTAL
           MOVE WS-DISCOUNT-AMOUNT TO VO-DISCOUNT-AMOUNT
           MOVE WS-TAX-AMOUNT TO VO-TAX-AMOUNT
           MOVE WS-TOTAL-AMOUNT TO VO-TOTAL-AMOUNT
           MOVE WS-PROFIT-MARGIN TO VO-PROFIT-MARGIN
           MOVE WS-CURRENT-DATE TO VO-PROCESSING-DATE
           
           WRITE VALIDATED-ORDER-RECORD
           
           ADD 1 TO WS-ORDERS-VALIDATED
           ADD WS-TOTAL-AMOUNT TO WS-TOTAL-ORDER-VALUE
           ADD WS-DISCOUNT-AMOUNT TO WS-TOTAL-DISCOUNT
           ADD WS-TAX-AMOUNT TO WS-TOTAL-TAX
           ADD WS-PROFIT-MARGIN TO WS-TOTAL-PROFIT.
       
       3800-WRITE-REJECTED-ORDER.
           MOVE OT-ORDER-ID TO RO-ORDER-ID
           MOVE OT-CUSTOMER-ID TO RO-CUSTOMER-ID
           MOVE WS-CURRENT-DATE TO RO-PROCESSING-DATE
           
           WRITE REJECTED-ORDER-RECORD
           
           ADD 1 TO WS-ORDERS-REJECTED.
       
       4000-GENERATE-SUMMARY-REPORT.
           DISPLAY 'GENERATING SUMMARY REPORT'
           
           MOVE WS-CURRENT-DATE TO WS-RPT-DATE
           MOVE WS-CURRENT-TIME TO WS-RPT-TIME
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-HEADER-1
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-HEADER-2
           WRITE SUMMARY-REPORT-RECORD FROM SPACES
           
           MOVE WS-ORDERS-READ TO WS-RPT-ORDERS-READ
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-LINE-1
           
           MOVE WS-ORDERS-VALIDATED TO WS-RPT-ORDERS-VALID
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-LINE-2
           
           MOVE WS-ORDERS-REJECTED TO WS-RPT-ORDERS-REJECT
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-LINE-3
           
           WRITE SUMMARY-REPORT-RECORD FROM SPACES
           
           MOVE WS-TOTAL-ORDER-VALUE TO WS-RPT-ORDER-VALUE
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-LINE-4
           
           MOVE WS-TOTAL-DISCOUNT TO WS-RPT-DISCOUNT
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-LINE-5
           
           MOVE WS-TOTAL-TAX TO WS-RPT-TAX
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-LINE-6
           
           MOVE WS-TOTAL-PROFIT TO WS-RPT-PROFIT
           WRITE SUMMARY-REPORT-RECORD FROM WS-REPORT-LINE-7
           
           DISPLAY 'SUMMARY REPORT GENERATED'.
       
       9000-TERMINATION.
           CLOSE CUSTOMER-MASTER-FILE
                 ORDER-TRANS-FILE
                 PRODUCT-CATALOG-FILE
                 PRICING-RULES-FILE
                 VALIDATED-ORDERS-FILE
                 REJECTED-ORDERS-FILE
                 SUMMARY-REPORT-FILE
                 AUDIT-LOG-FILE
           
           DISPLAY 'ORDER PROCESSING ETL COMPLETED'
           DISPLAY 'ORDERS READ: ' WS-ORDERS-READ
           DISPLAY 'ORDERS VALIDATED: ' WS-ORDERS-VALIDATED
           DISPLAY 'ORDERS REJECTED: ' WS-ORDERS-REJECTED.

