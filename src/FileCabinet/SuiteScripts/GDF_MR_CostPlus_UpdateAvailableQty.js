/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 * @Author: AYadav | SIKICH | 02/19/2026
 * @Description GDF | MR | CostPlus_UpdateAvailableQty
 *              Iterates all Cost Plus Store Inventory records, looks up the
 *              Available Inventory for each record's Item + Bin via an
 *              inventorybalance search, and updates custrecord_cp_inv_avail_qty.
 *              If no match is found the field is set to 0.
 *              Sends an error-summary email to the designated recipient(s)
 *              when any stage fails or a record cannot be updated.
 *
 * Version History:
 * 1.0  2026-02-19  Anand Yadav   Initial version
 */

define(['N/search', 'N/record', 'N/runtime', 'N/email', 'N/log'],
    
    (search, record, runtime, email, log) => {

        // ── Configuration ──────────────────────────────────────────────────────────
        const PARAM_EMAIL_RECIPIENTS = 'custscript_cp_inv_email_recipients';

        const getEmailRecipients = () =>
                runtime.getCurrentScript().getParameter({ name: PARAM_EMAIL_RECIPIENTS });

        const EMAIL_SENDER  = -5;

        /** Custom record script ID. */
        const CUSTOM_RECORD_TYPE = 'customrecord_cp_store_inventory';

        /** Field IDs on the custom record. */
        const FLD_ITEM      = 'custrecord_cp_store_inventory_item';
        const FLD_BIN       = 'custrecord_cp_store_bin';
        const FLD_AVAIL_QTY = 'custrecord_cp_inv_avail_qty';
        // ──────────────────────────────────────────────────────────────────────────

        // ── Helpers ───────────────────────────────────────────────────────────────


        // Send a plain-text email notification (success or error).
        const sendNotificationEmail  = (subject, body) => {
            try {
                    const EMAIL_RECIPIENTS  = getEmailRecipients();
                    log.debug('EMAIL_RECIPIENTS', EMAIL_RECIPIENTS);
                    if (!EMAIL_RECIPIENTS) {
                            log.error('sendNotificationEmail – config missing', `Script parameter "${PARAM_EMAIL_RECIPIENTS}" is empty or not set.`);
                            return;
                    }

                    email.send({
                            author    : EMAIL_SENDER,
                            recipients: EMAIL_RECIPIENTS,
                            subject   : `[Cost Plus Inv Sync] ${subject}`,
                            body
                    });

            } catch (e) {
                    log.error('sendErrorEmail failed', e.message);
            }
        };

        /**
        * Look up available qty for a specific item + bin from inventorybalance.
        * Returns the available quantity as a number, or 0 if not found.
        *
        * @param {string|number} itemId   – internal ID of the item
        * @param {string|number} binId    – internal ID of the bin
        * @param {string}        binName  – text/number of the bin (used for logging)
        */
        const getAvailableQty = (itemId, binId, binName) => {
            try {
                    const invSearch = search.create({
                            type: search.Type.INVENTORY_BALANCE,
                            filters: [
                                    ['location.name', search.Operator.CONTAINS,  'Cost Plus'],
                                    'AND',
                                    ['binnumber',     search.Operator.NONEOF,     '@NONE@'],
                                    'AND',
                                    ['item',          search.Operator.ANYOF,      itemId],
                                    'AND',
                                    ['binnumber',     search.Operator.ANYOF,      binId]
                            ],
                            columns: [
                                    search.createColumn({ name: 'item'      }),
                                    search.createColumn({ name: 'binnumber' }),
                                    search.createColumn({ name: 'available' })
                            ]
                    });

                    let availQty = 0;
                    invSearch.run().each(result => {
                            const val = result.getValue({ name: 'available' });
                            availQty  = val ? parseFloat(val) : 0;
                            return false; // only need first result
                    });
                    return availQty;

            } catch (e) {
                    log.error(`getAvailableQty – item ${itemId} bin ${binName}`, e.message);
                    throw e; // re-throw so the reduce stage can catch & report
            }
        };


        // ── Map/Reduce Stages ─────────────────────────────────────────────────────

        /**
        * getInputData
        * Returns a search of all active Cost Plus Store Inventory records,
        * projecting only the fields we need.  The platform streams these
        * as individual key/value pairs to the map stage without loading everything into memory at once.
        */
        const getInputData = (context) => {
                log.audit('getInputData', 'Building Cost Plus Store Inventory search …');
                try {
                        const cpStoreInvSearch = search.create({
                                type: CUSTOM_RECORD_TYPE,
                                filters: [
                                        ['isinactive', search.Operator.IS, false],
                                        //'AND',
                                        //['internalid', search.Operator.ANYOF, '1']
                                ],
                                columns: [
                                        search.createColumn({ name: 'internalid' }),
                                        search.createColumn({ name: FLD_ITEM     }),
                                        search.createColumn({ name: FLD_BIN      })
                                ]
                        });

                        const resultCount = cpStoreInvSearch.runPaged().count;
                        //log.audit('getInputData', `Cost Plus Store Inventory search returned ${resultCount} record(s).`);

                        return cpStoreInvSearch;
                } catch (e) {
                        const msg = `getInputData failed: ${e.message}`;
                        log.error('getInputData', msg);
                        sendNotificationEmail('getInputData Error', msg);
                        throw e;
                }
        }

        /**
        * map
        * Receives one Cost Plus Store Inventory search result at a time.
        * Extracts item + bin IDs, then emits them as the value keyed by
        * the custom record's internal ID.
        *
        * Key   → custom record internal ID (string)
        * Value → { recId, itemId, itemText, binId, binText }
        */
        const map = (context) => {
                try {
                        log.audit('map');
                        const result  = JSON.parse(context.value);
                        const values  = result.values;
                        //log.debug('values', values);

                        const recId    = result.id;
                        const itemId   = values[FLD_ITEM]?.value  || values[FLD_ITEM]  || '';
                        const itemText = values[FLD_ITEM]?.text   || '';
                        const binId    = values[FLD_BIN]?.value   || values[FLD_BIN]   || '';
                        const binText  = values[FLD_BIN]?.text    || '';

                        if (!recId) {
                                log.error('map – missing recId', JSON.stringify(values));
                                return;
                        }

                        //log.debug('context values', JSON.stringify({ recId, itemId, itemText, binId, binText }));
                        context.write({
                                key  : recId,
                                value: JSON.stringify({ recId, itemId, itemText, binId, binText })
                        });

                } catch (e) {
                        const msg = `map error – key ${context.key}: ${e.message}`;
                        log.error('map', msg);
                        sendNotificationEmail('Map Stage Error', msg);
                }
        }

        /**
        * reduce
        * Receives all values for a given key (custom record ID).
        * Looks up available qty from inventorybalance and updates the record.
        *
        * Because each custom record has a unique internal ID the key is
        * unique, so we always process exactly one value per key.
        */
        const reduce = (context) => {
                const recId = context.key;
                let   payload;

                try {
                        payload = JSON.parse(context.values[0]);
                        //log.debug('reduce- payload', payload);
                } catch (e) {
                        const msg = `reduce – could not parse payload for recId ${recId}: ${e.message}`;
                        log.error('reduce', msg);
                        sendNotificationEmail('Reduce Parse Error', msg);
                        return;
                }

                const { itemId, itemText, binId, binText } = payload;

                try {
                        // If item or bin is missing we cannot do a meaningful lookup → set 0
                        let availQty = 0;
                        if (itemId && binId) {
                                availQty = getAvailableQty(itemId, binId, binText || binId);
                                //log.debug('reduce- availQty', availQty);
                        } else {
                                log.audit('reduce – no item/bin', `recId ${recId} has no item (${itemId}) or bin (${binId}). Setting qty to 0.`);
                        }

                        record.submitFields({
                                type    : CUSTOM_RECORD_TYPE,
                                id      : recId,
                                values  : { [FLD_AVAIL_QTY]: availQty },
                                options : { enableSourcing: false, ignoreMandatoryFields: true }
                        });

                        log.audit('reduce – updated',
                            `recId=${recId} | item="${itemText}" | bin="${binText}" | availQty=${availQty}`);

                } catch (e) {
                        const msg = `reduce – failed to update recId ${recId} ` +
                            `(item: ${itemText||itemId}, bin: ${binText||binId}): ${e.message}`;
                        log.error('reduce', msg);
                        sendNotificationEmail('Reduce Update Error', msg);
                }
        }

        /**
        * summarize
        * Runs after all map/reduce work is done.
        * Logs overall stats and emails a consolidated error report if any
        * map or reduce errors were captured by the platform.
        */
        const summarize = (context) => {
                log.audit('summarize', `Usage: ${JSON.stringify({
                        seconds : context.seconds,
                        usage   : context.usage,
                        yields  : context.yields,
                        concurrency: context.concurrency
                })}`);

                const errors = [];

                // Collect map-stage errors recorded by the platform
                context.mapSummary.errors.iterator().each((key, err) => {
                        errors.push(`MAP  key=${key}: ${err}`);
                        return true;
                });

                // Collect reduce-stage errors recorded by the platform
                context.reduceSummary.errors.iterator().each((key, err) => {
                        errors.push(`REDUCE key=${key}: ${err}`);
                        return true;
                });

                if (errors.length) {
                        const body =
                            `The Cost Plus Store Inventory sync script encountered ${errors.length} error(s):\n\n` +
                            errors.join('\n') +
                            `\n\nScript: MR_CostPlus_UpdateAvailableQty` +
                            `\nCompleted in: ${context.seconds}s`;

                        log.error('summarize – errors found', body);
                        sendNotificationEmail(`${errors.length} Error(s) During Sync`, body);
                } else {
                        const body =
                            `The Cost Plus Store Inventory sync script completed successfully with no errors.\n\n` +
                            `Script: GDF | MR | CostPlus_UpdateAvailableQty\n` +
                            `Completed in: ${context.seconds}s`;

                        log.audit('summarize – success', body);
                        sendNotificationEmail('Sync Completed Successfully', body);
                }
        }

        return {getInputData, map, reduce, summarize}

    });
