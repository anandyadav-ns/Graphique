/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 * @Author: AYadav | SIKICH | 02/23/2026
 * @Description GDF | MR | ResaveItemFulfillments
 *              Map/Reduce script that loads a saved search (passed in via script parameter)
 *              returning Item Fulfillments for Tier 2/3 customers where a tracking number
 *              exists and the Shipping Confirmation Sent checkbox is unchecked.
 *              Re-saving the record triggers the User Event script that sends the email
 *              and checks the Confirmation Sent box.
 *
 * Version History:
 * 1.0  2026-02-23  Anand Yadav   Initial version
 */
define(['N/search', 'N/record', 'N/log', 'N/runtime'],
    
    (search, record, log, runtime) => {

        const getInputData = (context) => {
                log.debug('*** getInputData ***');
                const savedSearchId = runtime.getCurrentScript().getParameter({
                        name: 'custscript_mr_if_confirm_search'
                });

                log.audit('getInputData', 'Loading saved search: ' + savedSearchId);

                return search.load({ id: savedSearchId });
        }

        const map = (context) => {
                log.debug('*** map ***');
                const result   = JSON.parse(context.value);
                //log.debug('result', result);
                const id       = result.id;
                const tranid   = result.values['tranid']                                         || '';
                const tracking = result.values['custbody_gdf_tracking_number']                   || '';
                const tier     = result.values['custentity_sik_customer_tier.customer']['text']  || '';

                log.debug('map', `Queuing IF ${tranid} (id: ${id}) | Tier: ${tier} | Tracking: ${tracking}`);

                context.write({
                        key:   id,
                        value: { tranid, tracking, tier }
                });
        }

        const reduce = (context) => {
                log.debug('*** reduce ***');
                const id   = context.key;
                const info = JSON.parse(context.values[0]);

                try {
                        const rec = record.load({
                                type:      record.Type.ITEM_FULFILLMENT,
                                id:        id,
                                isDynamic: false
                        });

                        rec.save({
                                enableSourcing:        false,
                                ignoreMandatoryFields: true
                        });

                        log.audit('reduce', `Re-saved IF ${info.tranid} (id: ${id})`);

                } catch (e) {
                        log.error(`reduce - ERROR on IF ${info.tranid} (id: ${id})`, `${e.message}\n${e.stack}`);
                }
        }

        const summarize = (context) => {
                log.debug('*** summarize ***');
                log.audit('summarize', `Usage: ${context.usage} | Concurrency: ${context.concurrency} | Yields: ${context.yields}`);

                context.mapSummary.errors.iterator().each((key, err) => {
                        log.error('Map error - key: ' + key, err);
                        return true;
                });

                context.reduceSummary.errors.iterator().each((key, err) => {
                        log.error('Reduce error - key: ' + key, err);
                        return true;
                });
        }

        return {getInputData, map, reduce, summarize}

    });
